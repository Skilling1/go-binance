package binance

import (
	"encoding/json"
	stderrors "errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/adshao/go-binance/v2/common/websocket"
	simplejson "github.com/bitly/go-simplejson"
	"github.com/google/uuid"
	gorilla "github.com/gorilla/websocket"
)

// =============================================================================
// Constants
// =============================================================================

const (
	// MaxConcurrentSubscriptions defines the maximum concurrent subscriptions per connection
	// Reference: https://developers.binance.com/docs/binance-spot-api-docs/websocket-api/user-data-stream-requests
	MaxConcurrentSubscriptions = 1000

	// MaxLifetimeSubscriptions defines the maximum lifetime subscriptions per connection
	MaxLifetimeSubscriptions = 65535

	// PendingSubscriptionTimeout defines the timeout for pending subscription confirmations
	PendingSubscriptionTimeout = 30 * time.Second

	// PendingUnsubscribeTimeout defines the timeout for pending unsubscribe confirmations
	PendingUnsubscribeTimeout = 10 * time.Second
)

// =============================================================================
// Public Types
// =============================================================================

// WsMultiUserDataEvent wraps user data event with API key information
type WsMultiUserDataEvent struct {
	ApiKey          string // Identifies the event source (the API key that triggered this event)
	WsUserDataEvent        // Embedded original event
}

// WsMultiUserDataHandler handles multi-user data events
type WsMultiUserDataHandler func(event *WsMultiUserDataEvent)

// UserCredential represents user's API credentials for subscription
type UserCredential struct {
	ApiKey    string // API key
	SecretKey string // Secret key for signing
	KeyType   string // Signature type: "HMAC", "RSA", or "ED25519"
}

// CloseReason provides details about why the connection was closed
type CloseReason struct {
	Err        error  // The underlying error (nil if graceful close)
	IsGraceful bool   // True if closed by user calling Close()
	Message    string // Human-readable description
}

// SubscriptionLimits provides current subscription limit status
type SubscriptionLimits struct {
	CurrentCount    int     // Current active subscriptions
	LifetimeCount   int     // Total subscriptions made on this connection
	MaxConcurrent   int     // Maximum concurrent subscriptions allowed (1000)
	MaxLifetime     int     // Maximum lifetime subscriptions allowed (65535)
	ConcurrentUtil  float64 // Concurrent utilization (0.0 - 1.0)
	LifetimeUtil    float64 // Lifetime utilization (0.0 - 1.0)
	CanAcceptMore   bool    // Whether more subscriptions can be accepted
	RemainingConcur int     // Remaining concurrent subscription slots
	RemainingLifetm int     // Remaining lifetime subscription slots
}

// =============================================================================
// Internal Types
// =============================================================================

// subscriptionState represents the state of a subscription
type subscriptionState int

const (
	subscriptionStatePending   subscriptionState = iota // Waiting for confirmation
	subscriptionStateConfirmed                          // Successfully confirmed
	subscriptionStateFailed                             // Failed to subscribe
)

// subscriptionInfo tracks subscription state
type subscriptionInfo struct {
	apiKey         string
	subscriptionID int64 // Binance returns this as a number (0, 1, 2, ...)
	keyType        string
	secretKey      string
	state          subscriptionState
	subscribedAt   time.Time
	confirmedAt    time.Time
}

// pendingSubscription tracks pending subscription requests
type pendingSubscription struct {
	apiKey      string
	secretKey   string
	keyType     string
	timestamp   time.Time
	decremented int32 // Atomic flag: 1 if counter already decremented, 0 otherwise
}

// pendingUnsubscription tracks pending unsubscribe requests
type pendingUnsubscription struct {
	apiKey         string
	subscriptionID int64
	timestamp      time.Time
}

// =============================================================================
// Manager
// =============================================================================

// WsMultiUserDataManager manages multiple user data stream subscriptions on a single WebSocket connection.
//
// Key features:
//   - Single connection for multiple users (up to 1000 concurrent)
//   - Event routing by subscriptionId to identify which user triggered the event
//   - Dynamic subscription/unsubscription support
//   - Subscription limit monitoring and enforcement
//
// Thread-safety: All public methods are safe for concurrent use.
type WsMultiUserDataManager struct {
	// Connection management
	conn   *gorilla.Conn
	connMu sync.Mutex

	// Subscription tracking: apiKey -> info
	subscriptions   map[string]*subscriptionInfo
	subscriptionsMu sync.RWMutex

	// Reverse mapping: subscriptionID (int64) -> apiKey
	// Used to route incoming events to the correct handler
	idToApiKey   map[int64]string
	idToApiKeyMu sync.RWMutex

	// Pending subscriptions: requestID -> pending info
	pendingSubs   map[string]*pendingSubscription
	pendingSubsMu sync.Mutex

	// Pending unsubscriptions: requestID -> pending info
	pendingUnsubs   map[string]*pendingUnsubscription
	pendingUnsubsMu sync.Mutex

	// Subscription counters (protected by atomic operations)
	// These track the "optimistic" count - incremented when request is sent
	currentSubCount  int32
	lifetimeSubCount int32

	// Callbacks
	handler    WsMultiUserDataHandler
	errHandler ErrHandler

	// Configuration
	timeOffset int64

	// Lifecycle control
	doneC chan struct{}
	stopC chan struct{}

	// Close reason tracking
	closeReason *CloseReason
	closeOnce   sync.Once
	closeMu     sync.RWMutex

	// Cleanup ticker
	cleanupTicker *time.Ticker
}

// =============================================================================
// Constructor
// =============================================================================

// WsMultiUserDataServeSignature initializes a multi-user data stream subscription manager.
//
// This function establishes a WebSocket connection and subscribes multiple users' data streams
// on a single connection. Each user is identified by their API key, and events are routed
// to the handler with the corresponding ApiKey field set.
//
// Parameters:
//   - credentials: List of user credentials to subscribe (max 1000)
//   - timeOffset: Time offset in milliseconds for signature timestamp adjustment
//   - handler: Callback function invoked for each user data event
//   - errHandler: Callback function invoked for errors
//
// Returns:
//   - manager: The subscription manager instance for dynamic subscription management
//   - subscriptionErrors: Map of apiKey -> error for any failed initial subscriptions
//   - err: Connection-level error (nil if connection successful)
//
// Example:
//
//	manager, errs, err := WsMultiUserDataServeSignature(credentials, 0, handler, errHandler)
//	if err != nil {
//	    log.Fatal("Connection failed:", err)
//	}
//	for apiKey, subErr := range errs {
//	    if subErr != nil {
//	        log.Printf("Subscription failed for %s: %v", apiKey, subErr)
//	    }
//	}
func WsMultiUserDataServeSignature(
	credentials []UserCredential,
	timeOffset int64,
	handler WsMultiUserDataHandler,
	errHandler ErrHandler,
) (*WsMultiUserDataManager, map[string]error, error) {
	// Validate input
	if len(credentials) == 0 {
		return nil, nil, stderrors.New("at least one credential required")
	}
	if len(credentials) > MaxConcurrentSubscriptions {
		return nil, nil, fmt.Errorf("too many credentials: %d exceeds maximum %d",
			len(credentials), MaxConcurrentSubscriptions)
	}
	if handler == nil {
		return nil, nil, stderrors.New("handler cannot be nil")
	}
	if errHandler == nil {
		return nil, nil, stderrors.New("errHandler cannot be nil")
	}

	// Create WebSocket connection
	cfg := newWsConfig(getWsApiEndpoint())
	conn, err := WsGetReadWriteConnection(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create websocket connection: %w", err)
	}

	// Initialize manager
	manager := &WsMultiUserDataManager{
		conn:          conn,
		subscriptions: make(map[string]*subscriptionInfo, len(credentials)),
		idToApiKey:    make(map[int64]string, len(credentials)),
		pendingSubs:   make(map[string]*pendingSubscription, len(credentials)),
		pendingUnsubs: make(map[string]*pendingUnsubscription),
		handler:       handler,
		errHandler:    errHandler,
		timeOffset:    timeOffset,
		doneC:         make(chan struct{}),
		stopC:         make(chan struct{}),
		cleanupTicker: time.NewTicker(5 * time.Second),
	}

	// Start message processing loop
	go manager.messageLoop()

	// Start cleanup routine for timed-out pending operations
	go manager.cleanupLoop()

	// Batch subscribe all credentials
	subscriptionErrors := manager.Subscribe(credentials)

	return manager, subscriptionErrors, nil
}

// =============================================================================
// Message Processing
// =============================================================================

// messageLoop reads and processes WebSocket messages until connection closes
func (m *WsMultiUserDataManager) messageLoop() {
	defer func() {
		m.cleanupTicker.Stop()
		m.conn.Close()
		close(m.doneC)
	}()

	for {
		select {
		case <-m.stopC:
			// Graceful shutdown requested by user
			m.setCloseReason(&CloseReason{
				Err:        nil,
				IsGraceful: true,
				Message:    "closed by user",
			})
			return

		default:
			_, message, err := m.conn.ReadMessage()
			if err != nil {
				// Connection error
				m.setCloseReason(&CloseReason{
					Err:        err,
					IsGraceful: false,
					Message:    fmt.Sprintf("connection read error: %v", err),
				})
				m.errHandler(err)
				return
			}

			if err := m.processMessage(message); err != nil {
				m.errHandler(err)
			}
		}
	}
}

// processMessage dispatches incoming messages to appropriate handlers
func (m *WsMultiUserDataManager) processMessage(message []byte) error {
	j, err := newJSON(message)
	if err != nil {
		return fmt.Errorf("failed to parse message: %w", err)
	}

	// Check if this is a response message (has "id" field from our request)
	if id := j.Get("id").MustString(); id != "" {
		return m.handleResponseMessage(j, id)
	}

	// Otherwise, it's a pushed event message
	// Format: {"subscriptionId": N, "event": {...}}
	return m.handleEventMessage(message, j)
}

// handleResponseMessage processes subscription/unsubscription confirmations
func (m *WsMultiUserDataManager) handleResponseMessage(j *simplejson.Json, requestID string) error {
	status := j.Get("status").MustInt()

	if status == 200 {
		// Success - could be subscribe or unsubscribe confirmation
		return m.handleConfirmation(j, requestID)
	}

	// Error response
	return m.handleErrorResponse(j, requestID)
}

// handleConfirmation processes successful subscription/unsubscription
func (m *WsMultiUserDataManager) handleConfirmation(j *simplejson.Json, requestID string) error {
	// Check if this is a subscribe confirmation
	m.pendingSubsMu.Lock()
	if pending, exists := m.pendingSubs[requestID]; exists {
		delete(m.pendingSubs, requestID)
		m.pendingSubsMu.Unlock()

		// Extract subscriptionId from response
		// Format: {"id":"req-uuid","status":200,"result":{"subscriptionId":0}}
		subscriptionID := j.GetPath("result", "subscriptionId").MustInt64()

		// Update subscription info
		m.subscriptionsMu.Lock()
		info := &subscriptionInfo{
			apiKey:         pending.apiKey,
			subscriptionID: subscriptionID,
			keyType:        pending.keyType,
			secretKey:      pending.secretKey,
			state:          subscriptionStateConfirmed,
			subscribedAt:   pending.timestamp,
			confirmedAt:    time.Now(),
		}
		m.subscriptions[pending.apiKey] = info
		m.subscriptionsMu.Unlock()

		// Update reverse mapping for event routing
		m.idToApiKeyMu.Lock()
		m.idToApiKey[subscriptionID] = pending.apiKey
		m.idToApiKeyMu.Unlock()

		return nil
	}
	m.pendingSubsMu.Unlock()

	// Check if this is an unsubscribe confirmation
	m.pendingUnsubsMu.Lock()
	if pending, exists := m.pendingUnsubs[requestID]; exists {
		delete(m.pendingUnsubs, requestID)
		m.pendingUnsubsMu.Unlock()

		// Clean up subscription data now that server confirmed
		m.subscriptionsMu.Lock()
		delete(m.subscriptions, pending.apiKey)
		m.subscriptionsMu.Unlock()

		m.idToApiKeyMu.Lock()
		delete(m.idToApiKey, pending.subscriptionID)
		m.idToApiKeyMu.Unlock()

		// Decrement counter only after confirmation
		atomic.AddInt32(&m.currentSubCount, -1)

		return nil
	}
	m.pendingUnsubsMu.Unlock()

	// Unknown request ID - could be from a previous session or bug
	return nil
}

// handleErrorResponse processes failed subscription/unsubscription
func (m *WsMultiUserDataManager) handleErrorResponse(j *simplejson.Json, requestID string) error {
	code := j.Get("code").MustInt()
	msg := j.Get("msg").MustString()

	// Check if this is a subscribe error
	m.pendingSubsMu.Lock()
	if pending, exists := m.pendingSubs[requestID]; exists {
		delete(m.pendingSubs, requestID)
		m.pendingSubsMu.Unlock()

		// Decrement counters only once using atomic CAS
		if atomic.CompareAndSwapInt32(&pending.decremented, 0, 1) {
			atomic.AddInt32(&m.currentSubCount, -1)
			atomic.AddInt32(&m.lifetimeSubCount, -1)
		}

		return fmt.Errorf("subscription failed for %s: code=%d, msg=%s", pending.apiKey, code, msg)
	}
	m.pendingSubsMu.Unlock()

	// Check if this is an unsubscribe error
	m.pendingUnsubsMu.Lock()
	if pending, exists := m.pendingUnsubs[requestID]; exists {
		delete(m.pendingUnsubs, requestID)
		m.pendingUnsubsMu.Unlock()

		// Unsubscribe failed - restore the subscription state
		// (the subscription is still active on the server)
		return fmt.Errorf("unsubscription failed for %s: code=%d, msg=%s", pending.apiKey, code, msg)
	}
	m.pendingUnsubsMu.Unlock()

	return fmt.Errorf("unknown error response for request %s: code=%d, msg=%s", requestID, code, msg)
}

// handleEventMessage processes user data stream events
func (m *WsMultiUserDataManager) handleEventMessage(message []byte, j *simplejson.Json) error {
	// Event format from Binance:
	// {"subscriptionId": 0, "event": {"e": "outboundAccountPosition", ...}}

	// Extract subscriptionId (it's a number, not string!)
	subscriptionID, err := m.extractSubscriptionID(j)
	if err != nil {
		return err
	}

	// Find associated API key
	m.idToApiKeyMu.RLock()
	apiKey, exists := m.idToApiKey[subscriptionID]
	m.idToApiKeyMu.RUnlock()

	if !exists {
		return fmt.Errorf("received event for unknown subscriptionId: %d", subscriptionID)
	}

	// Parse user data event from the "event" field
	event := m.parseUserDataEvent(j)
	if event == nil {
		return stderrors.New("failed to parse user data event")
	}

	// Build and deliver multi-user event
	multiEvent := &WsMultiUserDataEvent{
		ApiKey:          apiKey,
		WsUserDataEvent: *event,
	}

	m.handler(multiEvent)
	return nil
}

// extractSubscriptionID extracts the subscriptionId from event message
func (m *WsMultiUserDataManager) extractSubscriptionID(j *simplejson.Json) (int64, error) {
	// Primary location: top-level "subscriptionId" field (as number)
	if subID, err := j.Get("subscriptionId").Int64(); err == nil {
		return subID, nil
	}

	// Fallback: try as string and convert
	if subIDStr := j.Get("subscriptionId").MustString(); subIDStr != "" {
		var subID int64
		if _, err := fmt.Sscanf(subIDStr, "%d", &subID); err == nil {
			return subID, nil
		}
	}

	// Nested in result
	if subID, err := j.GetPath("result", "subscriptionId").Int64(); err == nil {
		return subID, nil
	}

	return 0, stderrors.New("cannot extract subscriptionId from message")
}

// parseUserDataEvent parses user data event from the "event" field
func (m *WsMultiUserDataManager) parseUserDataEvent(j *simplejson.Json) *WsUserDataEvent {
	// Get the event payload - it's nested in the "event" field
	// Format: {"subscriptionId": N, "event": {"e": "...", "E": ..., ...}}
	var payload []byte

	if eventObj, ok := j.CheckGet("event"); ok {
		if eventMap, err := eventObj.Map(); err == nil {
			if raw, err := json.Marshal(eventMap); err == nil {
				payload = raw
			}
		}
	}

	// If no "event" field, try direct parsing (fallback for compatibility)
	if payload == nil {
		// Try "result" wrapper
		if result, ok := j.CheckGet("result"); ok {
			if resultMap, err := result.Map(); err == nil {
				if raw, err := json.Marshal(resultMap); err == nil {
					payload = raw
				}
			}
		}
	}

	// Last resort: try the whole message
	if payload == nil {
		var err error
		payload, err = j.MarshalJSON()
		if err != nil {
			return nil
		}
	}

	// Parse basic event
	event := new(WsUserDataEvent)
	if err := json.Unmarshal(payload, event); err != nil {
		return nil
	}

	// Extract event type and timestamp
	jj, _ := newJSON(payload)
	event.Event = UserDataEventType(jj.Get("e").MustString())
	event.Time = jj.Get("E").MustInt64()

	// Parse event-type-specific fields
	switch event.Event {
	case UserDataEventTypeOutboundAccountPosition:
		json.Unmarshal(payload, &event.AccountUpdate)
	case UserDataEventTypeBalanceUpdate:
		json.Unmarshal(payload, &event.BalanceUpdate)
	case UserDataEventTypeExecutionReport:
		json.Unmarshal(payload, &event.OrderUpdate)
	case UserDataEventTypeListStatus:
		json.Unmarshal(payload, &event.OCOUpdate)
	}

	return event
}

// =============================================================================
// Subscription Management
// =============================================================================

// Subscribe dynamically adds new subscriptions.
//
// This method sends subscription requests to the server and tracks them as pending.
// The actual confirmation happens asynchronously via the message loop.
// Use GetPendingCount() to check if all subscriptions have been confirmed.
//
// Returns a map of apiKey -> error for any immediate failures.
// An empty error map does not mean all subscriptions succeeded - it means
// the requests were sent successfully. Listen for errors via errHandler.
func (m *WsMultiUserDataManager) Subscribe(credentials []UserCredential) map[string]error {
	subscriptionErrors := make(map[string]error)

	// Check subscription limit
	if err := m.canSubscribe(len(credentials)); err != nil {
		for _, cred := range credentials {
			subscriptionErrors[cred.ApiKey] = err
		}
		return subscriptionErrors
	}

	// Subscribe each credential
	for _, cred := range credentials {
		if err := m.subscribeOne(cred); err != nil {
			subscriptionErrors[cred.ApiKey] = err
		}
	}

	return subscriptionErrors
}

// subscribeOne subscribes a single credential
func (m *WsMultiUserDataManager) subscribeOne(cred UserCredential) error {
	// Check if already subscribed or pending
	m.subscriptionsMu.RLock()
	_, exists := m.subscriptions[cred.ApiKey]
	m.subscriptionsMu.RUnlock()

	if exists {
		return stderrors.New("already subscribed")
	}

	// Check if pending
	m.pendingSubsMu.Lock()
	for _, pending := range m.pendingSubs {
		if pending.apiKey == cred.ApiKey {
			m.pendingSubsMu.Unlock()
			return stderrors.New("subscription already pending")
		}
	}
	m.pendingSubsMu.Unlock()

	// Build subscription request
	requestID := uuid.New().String()
	reqData := websocket.NewRequestData(
		requestID,
		cred.ApiKey,
		cred.SecretKey,
		m.timeOffset,
		cred.KeyType,
	)

	subscribeRequest, err := websocket.CreateRequest(
		reqData,
		websocket.UserDataStreamSubscribeSignatureSpotWsApiMethod,
		map[string]interface{}{},
	)
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	// Record pending subscription BEFORE sending (for proper cleanup on failure)
	m.pendingSubsMu.Lock()
	m.pendingSubs[requestID] = &pendingSubscription{
		apiKey:      cred.ApiKey,
		secretKey:   cred.SecretKey,
		keyType:     cred.KeyType,
		timestamp:   time.Now(),
		decremented: 0,
	}
	m.pendingSubsMu.Unlock()

	// Update counters optimistically
	atomic.AddInt32(&m.currentSubCount, 1)
	atomic.AddInt32(&m.lifetimeSubCount, 1)

	// Send subscription request
	m.connMu.Lock()
	err = m.conn.WriteMessage(gorilla.TextMessage, subscribeRequest)
	m.connMu.Unlock()

	if err != nil {
		// Send failed - clean up pending and counters
		m.pendingSubsMu.Lock()
		if pending, exists := m.pendingSubs[requestID]; exists {
			delete(m.pendingSubs, requestID)
			if atomic.CompareAndSwapInt32(&pending.decremented, 0, 1) {
				atomic.AddInt32(&m.currentSubCount, -1)
				atomic.AddInt32(&m.lifetimeSubCount, -1)
			}
		}
		m.pendingSubsMu.Unlock()
		return fmt.Errorf("failed to send request: %w", err)
	}

	return nil
}

// Unsubscribe dynamically removes subscriptions.
//
// This method sends unsubscribe requests and waits for server confirmation
// before removing the subscription from local tracking. This prevents
// event loss during the unsubscribe process.
//
// Returns a map of apiKey -> error for any failures.
func (m *WsMultiUserDataManager) Unsubscribe(apiKeys []string) map[string]error {
	unsubscribeErrors := make(map[string]error)

	for _, apiKey := range apiKeys {
		if err := m.unsubscribeOne(apiKey); err != nil {
			unsubscribeErrors[apiKey] = err
		}
	}

	return unsubscribeErrors
}

// unsubscribeOne unsubscribes a single API key
func (m *WsMultiUserDataManager) unsubscribeOne(apiKey string) error {
	// Find subscription info
	m.subscriptionsMu.RLock()
	info, exists := m.subscriptions[apiKey]
	m.subscriptionsMu.RUnlock()

	if !exists {
		return stderrors.New("not subscribed")
	}

	// Check if already pending unsubscribe
	m.pendingUnsubsMu.Lock()
	for _, pending := range m.pendingUnsubs {
		if pending.apiKey == apiKey {
			m.pendingUnsubsMu.Unlock()
			return stderrors.New("unsubscription already pending")
		}
	}
	m.pendingUnsubsMu.Unlock()

	// Build unsubscribe request
	requestID := uuid.New().String()
	reqData := websocket.NewRequestData(
		requestID,
		info.apiKey,
		info.secretKey,
		m.timeOffset,
		info.keyType,
	)

	unsubscribeRequest, err := websocket.CreateRequest(
		reqData,
		websocket.UserDataStreamUnsubscribeSignatureSpotWsApiMethod,
		map[string]interface{}{
			"subscriptionId": info.subscriptionID,
		},
	)
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	// Record pending unsubscription BEFORE sending
	m.pendingUnsubsMu.Lock()
	m.pendingUnsubs[requestID] = &pendingUnsubscription{
		apiKey:         apiKey,
		subscriptionID: info.subscriptionID,
		timestamp:      time.Now(),
	}
	m.pendingUnsubsMu.Unlock()

	// Send unsubscribe request
	m.connMu.Lock()
	err = m.conn.WriteMessage(gorilla.TextMessage, unsubscribeRequest)
	m.connMu.Unlock()

	if err != nil {
		// Send failed - clean up pending
		m.pendingUnsubsMu.Lock()
		delete(m.pendingUnsubs, requestID)
		m.pendingUnsubsMu.Unlock()
		return fmt.Errorf("failed to send request: %w", err)
	}

	return nil
}

// =============================================================================
// Query Methods
// =============================================================================

// GetSubscriptionCount returns current and lifetime subscription counts.
//
// Note: These counts are "optimistic" - they include pending subscriptions
// that haven't been confirmed yet. Use GetConfirmedCount() for confirmed-only counts.
func (m *WsMultiUserDataManager) GetSubscriptionCount() (current int, lifetime int) {
	return int(atomic.LoadInt32(&m.currentSubCount)), int(atomic.LoadInt32(&m.lifetimeSubCount))
}

// GetConfirmedCount returns the count of confirmed (active) subscriptions only.
func (m *WsMultiUserDataManager) GetConfirmedCount() int {
	m.subscriptionsMu.RLock()
	defer m.subscriptionsMu.RUnlock()

	count := 0
	for _, info := range m.subscriptions {
		if info.state == subscriptionStateConfirmed {
			count++
		}
	}
	return count
}

// GetPendingCount returns the count of pending subscription/unsubscription requests.
func (m *WsMultiUserDataManager) GetPendingCount() (subscriptions int, unsubscriptions int) {
	m.pendingSubsMu.Lock()
	subs := len(m.pendingSubs)
	m.pendingSubsMu.Unlock()

	m.pendingUnsubsMu.Lock()
	unsubs := len(m.pendingUnsubs)
	m.pendingUnsubsMu.Unlock()

	return subs, unsubs
}

// GetSubscribedKeys returns list of currently subscribed API keys (confirmed only).
func (m *WsMultiUserDataManager) GetSubscribedKeys() []string {
	m.subscriptionsMu.RLock()
	defer m.subscriptionsMu.RUnlock()

	keys := make([]string, 0, len(m.subscriptions))
	for key, info := range m.subscriptions {
		if info.state == subscriptionStateConfirmed {
			keys = append(keys, key)
		}
	}
	return keys
}

// GetLimits returns detailed subscription limit information.
//
// This is useful for monitoring and deciding when to create a new manager
// before hitting the lifetime limit.
func (m *WsMultiUserDataManager) GetLimits() SubscriptionLimits {
	current := int(atomic.LoadInt32(&m.currentSubCount))
	lifetime := int(atomic.LoadInt32(&m.lifetimeSubCount))

	return SubscriptionLimits{
		CurrentCount:    current,
		LifetimeCount:   lifetime,
		MaxConcurrent:   MaxConcurrentSubscriptions,
		MaxLifetime:     MaxLifetimeSubscriptions,
		ConcurrentUtil:  float64(current) / float64(MaxConcurrentSubscriptions),
		LifetimeUtil:    float64(lifetime) / float64(MaxLifetimeSubscriptions),
		CanAcceptMore:   current < MaxConcurrentSubscriptions && lifetime < MaxLifetimeSubscriptions,
		RemainingConcur: MaxConcurrentSubscriptions - current,
		RemainingLifetm: MaxLifetimeSubscriptions - lifetime,
	}
}

// IsSubscribed checks if the given API key is currently subscribed (confirmed).
func (m *WsMultiUserDataManager) IsSubscribed(apiKey string) bool {
	m.subscriptionsMu.RLock()
	defer m.subscriptionsMu.RUnlock()

	info, exists := m.subscriptions[apiKey]
	return exists && info.state == subscriptionStateConfirmed
}

// =============================================================================
// Lifecycle Management
// =============================================================================

// Close gracefully closes the manager and WebSocket connection.
//
// This method blocks until the connection is fully closed.
// After Close() returns, GetCloseReason() will return the close details.
func (m *WsMultiUserDataManager) Close() error {
	m.closeOnce.Do(func() {
		close(m.stopC)
	})
	<-m.doneC
	return nil
}

// Done returns a channel that closes when the connection terminates.
//
// This can be used to detect connection closure (both graceful and error).
func (m *WsMultiUserDataManager) Done() <-chan struct{} {
	return m.doneC
}

// Stop returns a channel that can be closed to stop the connection.
//
// Prefer using Close() for graceful shutdown with proper cleanup.
func (m *WsMultiUserDataManager) Stop() chan<- struct{} {
	return m.stopC
}

// GetCloseReason returns details about why the connection was closed.
//
// Returns nil if the connection is still active.
func (m *WsMultiUserDataManager) GetCloseReason() *CloseReason {
	m.closeMu.RLock()
	defer m.closeMu.RUnlock()
	return m.closeReason
}

// setCloseReason sets the close reason (called internally)
func (m *WsMultiUserDataManager) setCloseReason(reason *CloseReason) {
	m.closeMu.Lock()
	defer m.closeMu.Unlock()
	if m.closeReason == nil {
		m.closeReason = reason
	}
}

// =============================================================================
// Internal Helpers
// =============================================================================

// canSubscribe checks if new subscriptions can be added
func (m *WsMultiUserDataManager) canSubscribe(count int) error {
	current := int(atomic.LoadInt32(&m.currentSubCount))
	lifetime := int(atomic.LoadInt32(&m.lifetimeSubCount))

	if current+count > MaxConcurrentSubscriptions {
		return fmt.Errorf("concurrent subscription limit would be exceeded: current=%d, requested=%d, max=%d",
			current, count, MaxConcurrentSubscriptions)
	}

	if lifetime+count > MaxLifetimeSubscriptions {
		return fmt.Errorf("lifetime subscription limit would be exceeded: current=%d, requested=%d, max=%d",
			lifetime, count, MaxLifetimeSubscriptions)
	}

	return nil
}

// cleanupLoop periodically cleans up timed-out pending operations
func (m *WsMultiUserDataManager) cleanupLoop() {
	for {
		select {
		case <-m.stopC:
			return
		case <-m.doneC:
			return
		case <-m.cleanupTicker.C:
			m.cleanupTimedOutPending()
		}
	}
}

// cleanupTimedOutPending removes timed-out pending subscriptions/unsubscriptions
func (m *WsMultiUserDataManager) cleanupTimedOutPending() {
	now := time.Now()

	// Clean up timed-out pending subscriptions
	m.pendingSubsMu.Lock()
	for reqID, pending := range m.pendingSubs {
		if now.Sub(pending.timestamp) > PendingSubscriptionTimeout {
			delete(m.pendingSubs, reqID)

			// Decrement counters only once
			if atomic.CompareAndSwapInt32(&pending.decremented, 0, 1) {
				atomic.AddInt32(&m.currentSubCount, -1)
				atomic.AddInt32(&m.lifetimeSubCount, -1)
			}

			m.errHandler(fmt.Errorf("subscription confirmation timeout for %s (waited %v)",
				pending.apiKey, PendingSubscriptionTimeout))
		}
	}
	m.pendingSubsMu.Unlock()

	// Clean up timed-out pending unsubscriptions
	m.pendingUnsubsMu.Lock()
	for reqID, pending := range m.pendingUnsubs {
		if now.Sub(pending.timestamp) > PendingUnsubscribeTimeout {
			delete(m.pendingUnsubs, reqID)

			// Force remove the subscription locally since server didn't confirm
			m.subscriptionsMu.Lock()
			delete(m.subscriptions, pending.apiKey)
			m.subscriptionsMu.Unlock()

			m.idToApiKeyMu.Lock()
			delete(m.idToApiKey, pending.subscriptionID)
			m.idToApiKeyMu.Unlock()

			atomic.AddInt32(&m.currentSubCount, -1)

			m.errHandler(fmt.Errorf("unsubscription confirmation timeout for %s (waited %v)",
				pending.apiKey, PendingUnsubscribeTimeout))
		}
	}
	m.pendingUnsubsMu.Unlock()
}
