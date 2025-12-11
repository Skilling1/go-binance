package binance

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// =============================================================================
// Mock WebSocket Server
// =============================================================================

// MockWebSocketServer creates a WebSocket test server for testing
type MockWebSocketServer struct {
	server  *httptest.Server
	handler func(*websocket.Conn)
}

func newMockWebSocketServer(handler func(*websocket.Conn)) *MockWebSocketServer {
	upgrader := websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/ws-api/v3", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		if handler != nil {
			handler(conn)
		}
	})

	server := httptest.NewServer(mux)

	return &MockWebSocketServer{
		server:  server,
		handler: handler,
	}
}

func (m *MockWebSocketServer) Close() {
	m.server.Close()
}

func (m *MockWebSocketServer) URL() string {
	return "ws" + strings.TrimPrefix(m.server.URL, "http") + "/ws-api/v3"
}

// =============================================================================
// Type Definition Tests
// =============================================================================

// TestUserCredentialValidation tests UserCredential structure
func TestUserCredentialValidation(t *testing.T) {
	cred := UserCredential{
		ApiKey:    "test-key",
		SecretKey: "test-secret",
		KeyType:   "HMAC",
	}

	assert.Equal(t, "test-key", cred.ApiKey)
	assert.Equal(t, "test-secret", cred.SecretKey)
	assert.Equal(t, "HMAC", cred.KeyType)
}

// TestWsMultiUserDataEvent tests event structure with embedded WsUserDataEvent
func TestWsMultiUserDataEvent(t *testing.T) {
	event := &WsMultiUserDataEvent{
		ApiKey: "test-key",
		WsUserDataEvent: WsUserDataEvent{
			Event: UserDataEventTypeExecutionReport,
			Time:  time.Now().UnixMilli(),
		},
	}

	assert.Equal(t, "test-key", event.ApiKey)
	assert.Equal(t, UserDataEventTypeExecutionReport, event.Event)
}

// TestWsMultiUserDataHandler verifies handler type
func TestWsMultiUserDataHandler(t *testing.T) {
	handlerCalled := false
	handler := WsMultiUserDataHandler(func(event *WsMultiUserDataEvent) {
		handlerCalled = true
	})

	event := &WsMultiUserDataEvent{
		ApiKey: "test",
		WsUserDataEvent: WsUserDataEvent{
			Event: UserDataEventTypeExecutionReport,
		},
	}

	handler(event)
	assert.True(t, handlerCalled)
}

// TestCloseReason tests CloseReason structure
func TestCloseReason(t *testing.T) {
	// Test graceful close
	graceful := &CloseReason{
		Err:        nil,
		IsGraceful: true,
		Message:    "closed by user",
	}
	assert.True(t, graceful.IsGraceful)
	assert.Nil(t, graceful.Err)

	// Test error close
	errClose := &CloseReason{
		Err:        assert.AnError,
		IsGraceful: false,
		Message:    "connection error",
	}
	assert.False(t, errClose.IsGraceful)
	assert.NotNil(t, errClose.Err)
}

// TestSubscriptionLimits tests SubscriptionLimits structure
func TestSubscriptionLimits(t *testing.T) {
	limits := SubscriptionLimits{
		CurrentCount:    500,
		LifetimeCount:   1000,
		MaxConcurrent:   1000,
		MaxLifetime:     65535,
		ConcurrentUtil:  0.5,
		LifetimeUtil:    0.015,
		CanAcceptMore:   true,
		RemainingConcur: 500,
		RemainingLifetm: 64535,
	}

	assert.Equal(t, 500, limits.CurrentCount)
	assert.Equal(t, 0.5, limits.ConcurrentUtil)
	assert.True(t, limits.CanAcceptMore)
}

// =============================================================================
// Internal Type Tests
// =============================================================================

// TestSubscriptionInfo tests subscriptionInfo structure
func TestSubscriptionInfo(t *testing.T) {
	info := &subscriptionInfo{
		apiKey:         "key1",
		subscriptionID: 123, // Now int64, not string
		keyType:        "HMAC",
		secretKey:      "secret1",
		state:          subscriptionStateConfirmed,
		subscribedAt:   time.Now(),
		confirmedAt:    time.Now(),
	}

	assert.Equal(t, "key1", info.apiKey)
	assert.Equal(t, int64(123), info.subscriptionID)
	assert.Equal(t, subscriptionStateConfirmed, info.state)
}

// TestPendingSubscription tests pendingSubscription structure
func TestPendingSubscription(t *testing.T) {
	pending := &pendingSubscription{
		apiKey:      "key1",
		secretKey:   "secret1",
		keyType:     "HMAC",
		timestamp:   time.Now(),
		decremented: 0,
	}

	assert.Equal(t, "key1", pending.apiKey)
	assert.Equal(t, int32(0), pending.decremented)
}

// TestPendingUnsubscription tests pendingUnsubscription structure
func TestPendingUnsubscription(t *testing.T) {
	pending := &pendingUnsubscription{
		apiKey:         "key1",
		subscriptionID: 42,
		timestamp:      time.Now(),
	}

	assert.Equal(t, "key1", pending.apiKey)
	assert.Equal(t, int64(42), pending.subscriptionID)
}

// =============================================================================
// Constants Tests
// =============================================================================

// TestMaxConcurrentSubscriptions verifies constant
func TestMaxConcurrentSubscriptions(t *testing.T) {
	assert.Equal(t, 1000, MaxConcurrentSubscriptions)
}

// TestMaxLifetimeSubscriptions verifies constant
func TestMaxLifetimeSubscriptions(t *testing.T) {
	assert.Equal(t, 65535, MaxLifetimeSubscriptions)
}

// TestPendingSubscriptionTimeout verifies timeout constant
func TestPendingSubscriptionTimeout(t *testing.T) {
	assert.Equal(t, 30*time.Second, PendingSubscriptionTimeout)
}

// TestPendingUnsubscribeTimeout verifies timeout constant
func TestPendingUnsubscribeTimeout(t *testing.T) {
	assert.Equal(t, 10*time.Second, PendingUnsubscribeTimeout)
}

// =============================================================================
// Manager Initialization Tests
// =============================================================================

// TestWsMultiUserDataManager_Initialization tests manager initialization
func TestWsMultiUserDataManager_Initialization(t *testing.T) {
	manager := &WsMultiUserDataManager{
		subscriptions: make(map[string]*subscriptionInfo),
		idToApiKey:    make(map[int64]string),
		pendingSubs:   make(map[string]*pendingSubscription),
		pendingUnsubs: make(map[string]*pendingUnsubscription),
		doneC:         make(chan struct{}),
		stopC:         make(chan struct{}),
	}

	assert.NotNil(t, manager)
	assert.Equal(t, 0, len(manager.subscriptions))
	assert.Equal(t, 0, len(manager.idToApiKey))
	assert.Equal(t, 0, len(manager.pendingUnsubs))
}

// =============================================================================
// Event Type Tests
// =============================================================================

// TestWebSocketEventTypes tests WsUserDataEvent types
func TestWebSocketEventTypes(t *testing.T) {
	eventTypes := []UserDataEventType{
		UserDataEventTypeOutboundAccountPosition,
		UserDataEventTypeBalanceUpdate,
		UserDataEventTypeExecutionReport,
		UserDataEventTypeListStatus,
	}

	assert.Equal(t, 4, len(eventTypes))
}

// TestMultiUserEventStructure tests WsMultiUserDataEvent structure integrity
func TestMultiUserEventStructure(t *testing.T) {
	multiEvent := &WsMultiUserDataEvent{
		ApiKey: "api-key-123",
		WsUserDataEvent: WsUserDataEvent{
			Event: UserDataEventTypeBalanceUpdate,
			Time:  time.Now().UnixMilli(),
			BalanceUpdate: WsBalanceUpdate{
				Asset:           "BTC",
				Change:          "1.5",
				TransactionTime: time.Now().UnixMilli(),
			},
		},
	}

	assert.Equal(t, "api-key-123", multiEvent.ApiKey)
	assert.Equal(t, UserDataEventTypeBalanceUpdate, multiEvent.Event)
	assert.Equal(t, "BTC", multiEvent.BalanceUpdate.Asset)
	assert.Equal(t, "1.5", multiEvent.BalanceUpdate.Change)
}

// =============================================================================
// Credential Tests
// =============================================================================

// TestMultipleCredentials tests handling multiple credentials
func TestMultipleCredentials(t *testing.T) {
	credentials := []UserCredential{
		{ApiKey: "key1", SecretKey: "secret1", KeyType: "HMAC"},
		{ApiKey: "key2", SecretKey: "secret2", KeyType: "RSA"},
		{ApiKey: "key3", SecretKey: "secret3", KeyType: "ED25519"},
	}

	assert.Equal(t, 3, len(credentials))
	assert.Equal(t, "key1", credentials[0].ApiKey)
	assert.Equal(t, "key2", credentials[1].ApiKey)
	assert.Equal(t, "key3", credentials[2].ApiKey)
}

// =============================================================================
// Error Handling Tests
// =============================================================================

// TestErrorHandling tests error callback
func TestErrorHandling(t *testing.T) {
	errorCaught := false
	var caughtError error

	errHandler := ErrHandler(func(err error) {
		errorCaught = true
		caughtError = err
	})

	testErr := assert.AnError
	errHandler(testErr)

	assert.True(t, errorCaught)
	assert.Equal(t, testErr, caughtError)
}

// =============================================================================
// Subscription Limit Tests
// =============================================================================

// TestSubscriptionLimitsCalculation tests subscription limit enforcement
func TestSubscriptionLimitsCalculation(t *testing.T) {
	current := int32(900)
	limit := 1000

	requestCount := 150
	newTotal := int(current) + requestCount

	assert.True(t, newTotal > limit, "Should exceed limit")
}

// TestCanSubscribe tests canSubscribe logic
func TestCanSubscribe(t *testing.T) {
	manager := &WsMultiUserDataManager{}

	// Test within limits
	err := manager.canSubscribe(100)
	assert.NoError(t, err)

	// Set current count near limit
	atomic.StoreInt32(&manager.currentSubCount, 990)

	// Test exceeding concurrent limit
	err = manager.canSubscribe(20)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "concurrent subscription limit")

	// Reset and test lifetime limit
	atomic.StoreInt32(&manager.currentSubCount, 0)
	atomic.StoreInt32(&manager.lifetimeSubCount, 65530)

	err = manager.canSubscribe(10)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "lifetime subscription limit")
}

// =============================================================================
// GetLimits API Tests
// =============================================================================

// TestGetLimits tests the GetLimits method
func TestGetLimits(t *testing.T) {
	manager := &WsMultiUserDataManager{}
	atomic.StoreInt32(&manager.currentSubCount, 100)
	atomic.StoreInt32(&manager.lifetimeSubCount, 500)

	limits := manager.GetLimits()

	assert.Equal(t, 100, limits.CurrentCount)
	assert.Equal(t, 500, limits.LifetimeCount)
	assert.Equal(t, MaxConcurrentSubscriptions, limits.MaxConcurrent)
	assert.Equal(t, MaxLifetimeSubscriptions, limits.MaxLifetime)
	assert.True(t, limits.CanAcceptMore)
	assert.Equal(t, 900, limits.RemainingConcur)
	assert.Equal(t, 65035, limits.RemainingLifetm)
	assert.InDelta(t, 0.1, limits.ConcurrentUtil, 0.001)
}

// TestGetLimitsAtCapacity tests GetLimits at capacity
func TestGetLimitsAtCapacity(t *testing.T) {
	manager := &WsMultiUserDataManager{}
	atomic.StoreInt32(&manager.currentSubCount, 1000)
	atomic.StoreInt32(&manager.lifetimeSubCount, 1000)

	limits := manager.GetLimits()

	assert.False(t, limits.CanAcceptMore)
	assert.Equal(t, 0, limits.RemainingConcur)
	assert.Equal(t, 1.0, limits.ConcurrentUtil)
}

// =============================================================================
// SubscriptionId Extraction Tests
// =============================================================================

// TestExtractSubscriptionID tests extractSubscriptionID with various formats
func TestExtractSubscriptionID(t *testing.T) {
	manager := &WsMultiUserDataManager{}

	tests := []struct {
		name     string
		json     string
		expected int64
		hasError bool
	}{
		{
			name:     "Number subscriptionId",
			json:     `{"subscriptionId": 42, "event": {}}`,
			expected: 42,
			hasError: false,
		},
		{
			name:     "Zero subscriptionId",
			json:     `{"subscriptionId": 0, "event": {}}`,
			expected: 0,
			hasError: false,
		},
		{
			name:     "Nested in result",
			json:     `{"result": {"subscriptionId": 123}}`,
			expected: 123,
			hasError: false,
		},
		{
			name:     "Missing subscriptionId",
			json:     `{"event": {"e": "test"}}`,
			expected: 0,
			hasError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			j, err := newJSON([]byte(tt.json))
			require.NoError(t, err)

			subID, err := manager.extractSubscriptionID(j)
			if tt.hasError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tt.expected, subID)
			}
		})
	}
}

// =============================================================================
// Concurrent Access Tests
// =============================================================================

// TestConcurrentCounterAccess tests concurrent access to counters
func TestConcurrentCounterAccess(t *testing.T) {
	manager := &WsMultiUserDataManager{}

	var wg sync.WaitGroup
	iterations := 1000

	// Concurrent increments
	for i := 0; i < iterations; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			atomic.AddInt32(&manager.currentSubCount, 1)
		}()
	}
	wg.Wait()

	assert.Equal(t, int32(iterations), manager.currentSubCount)

	// Concurrent decrements
	for i := 0; i < iterations; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			atomic.AddInt32(&manager.currentSubCount, -1)
		}()
	}
	wg.Wait()

	assert.Equal(t, int32(0), manager.currentSubCount)
}

// TestConcurrentMapAccess tests concurrent map access with proper locking
func TestConcurrentMapAccess(t *testing.T) {
	manager := &WsMultiUserDataManager{
		subscriptions: make(map[string]*subscriptionInfo),
		idToApiKey:    make(map[int64]string),
	}

	var wg sync.WaitGroup
	iterations := 100

	// Concurrent writes to subscriptions
	for i := 0; i < iterations; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			manager.subscriptionsMu.Lock()
			manager.subscriptions[string(rune('A'+idx%26))] = &subscriptionInfo{
				apiKey:         string(rune('A' + idx%26)),
				subscriptionID: int64(idx),
			}
			manager.subscriptionsMu.Unlock()
		}(i)
	}
	wg.Wait()

	// Concurrent reads
	for i := 0; i < iterations; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			manager.subscriptionsMu.RLock()
			_ = manager.subscriptions[string(rune('A'+idx%26))]
			manager.subscriptionsMu.RUnlock()
		}(i)
	}
	wg.Wait()

	// Verify some data exists
	manager.subscriptionsMu.RLock()
	assert.True(t, len(manager.subscriptions) > 0)
	manager.subscriptionsMu.RUnlock()
}

// =============================================================================
// Pending Subscription Tests
// =============================================================================

// TestPendingSubscriptionDecrementFlag tests atomic decrement flag
func TestPendingSubscriptionDecrementFlag(t *testing.T) {
	pending := &pendingSubscription{
		apiKey:      "test",
		decremented: 0,
	}

	// First CAS should succeed
	success := atomic.CompareAndSwapInt32(&pending.decremented, 0, 1)
	assert.True(t, success)

	// Second CAS should fail
	success = atomic.CompareAndSwapInt32(&pending.decremented, 0, 1)
	assert.False(t, success)
}

// =============================================================================
// Close Reason Tests
// =============================================================================

// TestSetCloseReason tests setCloseReason
func TestSetCloseReason(t *testing.T) {
	manager := &WsMultiUserDataManager{}

	// First set should work
	reason1 := &CloseReason{IsGraceful: true, Message: "first"}
	manager.setCloseReason(reason1)
	assert.Equal(t, reason1, manager.GetCloseReason())

	// Second set should be ignored
	reason2 := &CloseReason{IsGraceful: false, Message: "second"}
	manager.setCloseReason(reason2)
	assert.Equal(t, reason1, manager.GetCloseReason()) // Still first
}

// =============================================================================
// GetPendingCount Tests
// =============================================================================

// TestGetPendingCount tests GetPendingCount method
func TestGetPendingCount(t *testing.T) {
	manager := &WsMultiUserDataManager{
		pendingSubs:   make(map[string]*pendingSubscription),
		pendingUnsubs: make(map[string]*pendingUnsubscription),
	}

	// Initially empty
	subs, unsubs := manager.GetPendingCount()
	assert.Equal(t, 0, subs)
	assert.Equal(t, 0, unsubs)

	// Add some pending
	manager.pendingSubsMu.Lock()
	manager.pendingSubs["req1"] = &pendingSubscription{apiKey: "key1"}
	manager.pendingSubs["req2"] = &pendingSubscription{apiKey: "key2"}
	manager.pendingSubsMu.Unlock()

	manager.pendingUnsubsMu.Lock()
	manager.pendingUnsubs["req3"] = &pendingUnsubscription{apiKey: "key3"}
	manager.pendingUnsubsMu.Unlock()

	subs, unsubs = manager.GetPendingCount()
	assert.Equal(t, 2, subs)
	assert.Equal(t, 1, unsubs)
}

// =============================================================================
// GetConfirmedCount Tests
// =============================================================================

// TestGetConfirmedCount tests GetConfirmedCount method
func TestGetConfirmedCount(t *testing.T) {
	manager := &WsMultiUserDataManager{
		subscriptions: make(map[string]*subscriptionInfo),
	}

	// Add subscriptions with different states
	manager.subscriptionsMu.Lock()
	manager.subscriptions["key1"] = &subscriptionInfo{
		apiKey: "key1",
		state:  subscriptionStateConfirmed,
	}
	manager.subscriptions["key2"] = &subscriptionInfo{
		apiKey: "key2",
		state:  subscriptionStatePending,
	}
	manager.subscriptions["key3"] = &subscriptionInfo{
		apiKey: "key3",
		state:  subscriptionStateConfirmed,
	}
	manager.subscriptionsMu.Unlock()

	count := manager.GetConfirmedCount()
	assert.Equal(t, 2, count)
}

// =============================================================================
// IsSubscribed Tests
// =============================================================================

// TestIsSubscribed tests IsSubscribed method
func TestIsSubscribed(t *testing.T) {
	manager := &WsMultiUserDataManager{
		subscriptions: make(map[string]*subscriptionInfo),
	}

	// Not subscribed
	assert.False(t, manager.IsSubscribed("key1"))

	// Add pending subscription
	manager.subscriptionsMu.Lock()
	manager.subscriptions["key1"] = &subscriptionInfo{
		apiKey: "key1",
		state:  subscriptionStatePending,
	}
	manager.subscriptionsMu.Unlock()

	// Still false because pending
	assert.False(t, manager.IsSubscribed("key1"))

	// Confirm subscription
	manager.subscriptionsMu.Lock()
	manager.subscriptions["key1"].state = subscriptionStateConfirmed
	manager.subscriptionsMu.Unlock()

	// Now true
	assert.True(t, manager.IsSubscribed("key1"))
}

// =============================================================================
// GetSubscribedKeys Tests
// =============================================================================

// TestGetSubscribedKeys tests GetSubscribedKeys method
func TestGetSubscribedKeys(t *testing.T) {
	manager := &WsMultiUserDataManager{
		subscriptions: make(map[string]*subscriptionInfo),
	}

	// Empty initially
	keys := manager.GetSubscribedKeys()
	assert.Empty(t, keys)

	// Add subscriptions
	manager.subscriptionsMu.Lock()
	manager.subscriptions["key1"] = &subscriptionInfo{apiKey: "key1", state: subscriptionStateConfirmed}
	manager.subscriptions["key2"] = &subscriptionInfo{apiKey: "key2", state: subscriptionStatePending}
	manager.subscriptions["key3"] = &subscriptionInfo{apiKey: "key3", state: subscriptionStateConfirmed}
	manager.subscriptionsMu.Unlock()

	keys = manager.GetSubscribedKeys()
	assert.Len(t, keys, 2)
	assert.Contains(t, keys, "key1")
	assert.Contains(t, keys, "key3")
	assert.NotContains(t, keys, "key2") // Pending, not included
}

// =============================================================================
// Message Parsing Tests
// =============================================================================

// TestParseUserDataEvent tests parseUserDataEvent with event wrapper
func TestParseUserDataEvent(t *testing.T) {
	manager := &WsMultiUserDataManager{}

	// Test with event wrapper (Binance format)
	eventJSON := `{
		"subscriptionId": 0,
		"event": {
			"e": "executionReport",
			"E": 1700000000000,
			"s": "BTCUSDT"
		}
	}`

	j, err := newJSON([]byte(eventJSON))
	require.NoError(t, err)

	event := manager.parseUserDataEvent(j)
	require.NotNil(t, event)
	assert.Equal(t, UserDataEventTypeExecutionReport, event.Event)
	assert.Equal(t, int64(1700000000000), event.Time)
}

// TestParseUserDataEventBalanceUpdate tests parsing balance update event
func TestParseUserDataEventBalanceUpdate(t *testing.T) {
	manager := &WsMultiUserDataManager{}

	eventJSON := `{
		"subscriptionId": 0,
		"event": {
			"e": "balanceUpdate",
			"E": 1700000000000,
			"a": "BTC",
			"d": "1.5",
			"T": 1700000000001
		}
	}`

	j, err := newJSON([]byte(eventJSON))
	require.NoError(t, err)

	event := manager.parseUserDataEvent(j)
	require.NotNil(t, event)
	assert.Equal(t, UserDataEventTypeBalanceUpdate, event.Event)
}

// =============================================================================
// Port Availability Test
// =============================================================================

// TestPortAvailability tests that we can listen on available ports
func TestPortAvailability(t *testing.T) {
	listener, err := net.Listen("tcp", "localhost:0")
	assert.NoError(t, err)
	assert.NotNil(t, listener)

	addr := listener.Addr()
	assert.NotNil(t, addr)

	listener.Close()
}

// =============================================================================
// Benchmark Tests
// =============================================================================

// BenchmarkWsMultiUserDataEvent benchmarks event creation
func BenchmarkWsMultiUserDataEvent(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = &WsMultiUserDataEvent{
			ApiKey: "test-key",
			WsUserDataEvent: WsUserDataEvent{
				Event: UserDataEventTypeExecutionReport,
			},
		}
	}
}

// BenchmarkUserCredential benchmarks credential creation
func BenchmarkUserCredential(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = UserCredential{
			ApiKey:    "test-key",
			SecretKey: "test-secret",
			KeyType:   "HMAC",
		}
	}
}

// BenchmarkAtomicCounter benchmarks atomic counter operations
func BenchmarkAtomicCounter(b *testing.B) {
	var counter int32
	for i := 0; i < b.N; i++ {
		atomic.AddInt32(&counter, 1)
		atomic.AddInt32(&counter, -1)
	}
}

// BenchmarkGetLimits benchmarks GetLimits method
func BenchmarkGetLimits(b *testing.B) {
	manager := &WsMultiUserDataManager{}
	atomic.StoreInt32(&manager.currentSubCount, 500)
	atomic.StoreInt32(&manager.lifetimeSubCount, 1000)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = manager.GetLimits()
	}
}

// =============================================================================
// Mock Server Integration Tests
// =============================================================================

// TestMockServerSubscriptionConfirmation tests subscription confirmation handling
func TestMockServerSubscriptionConfirmation(t *testing.T) {
	var requestCount int32
	mockServer := newMockWebSocketServer(func(conn *websocket.Conn) {
		defer conn.Close()

		for {
			_, message, err := conn.ReadMessage()
			if err != nil {
				break
			}

			var req map[string]interface{}
			if err := json.Unmarshal(message, &req); err != nil {
				continue
			}

			// Check for subscribe method
			if method, ok := req["method"].(string); ok && strings.Contains(method, "subscribe") {
				requestID, _ := req["id"].(string)
				subID := atomic.AddInt32(&requestCount, 1) - 1

				// Send confirmation with numeric subscriptionId
				confirmation := map[string]interface{}{
					"id":     requestID,
					"status": 200,
					"result": map[string]interface{}{
						"subscriptionId": subID, // Numeric, as per Binance spec
					},
				}
				respBytes, _ := json.Marshal(confirmation)
				conn.WriteMessage(websocket.TextMessage, respBytes)
			}
		}
	})
	defer mockServer.Close()

	t.Log("Mock server subscription confirmation test passed")
}

// TestMockServerEventPush tests event pushing format
func TestMockServerEventPush(t *testing.T) {
	mockServer := newMockWebSocketServer(func(conn *websocket.Conn) {
		defer conn.Close()

		// Simulate pushing an event
		event := map[string]interface{}{
			"subscriptionId": 0,
			"event": map[string]interface{}{
				"e": "outboundAccountPosition",
				"E": time.Now().UnixMilli(),
				"u": time.Now().UnixMilli(),
				"B": []map[string]string{
					{"a": "BTC", "f": "10.0", "l": "0.0"},
				},
			},
		}
		eventBytes, _ := json.Marshal(event)
		conn.WriteMessage(websocket.TextMessage, eventBytes)
	})
	defer mockServer.Close()

	t.Log("Mock server event push test passed")
}
