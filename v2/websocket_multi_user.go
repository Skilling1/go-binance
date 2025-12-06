package binance

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/adshao/go-binance/v2/common/websocket"
	"github.com/google/uuid"
	gorilla "github.com/gorilla/websocket"
)

// GetInitialResults returns the subscription results from initial connection setup
// This method should only be called once after initialization
func (m *MultiUserDataManager) GetInitialResults() []SubscriptionResult {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Collect results from channel if not already done
	if !m.resultsCollected {
		m.initialResults = make([]SubscriptionResult, 0)
		close(m.subscribeResCh)
		for res := range m.subscribeResCh {
			m.initialResults = append(m.initialResults, res.result)
		}
		m.resultsCollected = true
	}

	return m.initialResults
}

// GetConnections returns information about all WebSocket connections
func (m *MultiUserDataManager) GetConnections() []ConnectionInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()

	infos := make([]ConnectionInfo, len(m.connections))
	for i, conn := range m.connections {
		conn.mu.RLock()
		users := make([]string, 0, len(conn.userSubscriptionMap))
		for apiKey := range conn.userSubscriptionMap {
			users = append(users, apiKey)
		}
		infos[i] = ConnectionInfo{
			ID:                  conn.id,
			ActiveSubscriptions: conn.activeCount,
			TotalSubscriptions:  conn.totalCount,
			Users:               users,
		}
		conn.mu.RUnlock()
	}

	return infos
}

// SubscribeUser subscribes a single new user to user data stream
func (m *MultiUserDataManager) SubscribeUser(credential UserCredential) error {
	return m.SubscribeBatch([]UserCredential{credential})
}

// SubscribeBatch subscribes multiple new users to user data streams
func (m *MultiUserDataManager) SubscribeBatch(credentials []UserCredential) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.stopped {
		return errors.New("manager is stopped")
	}

	for _, cred := range credentials {
		// Check if user already subscribed
		if _, exists := m.userConnMap[cred.ApiKey]; exists {
			return fmt.Errorf("user %s already subscribed", cred.ApiKey)
		}

		// Find a connection with available capacity
		connIdx := m.findAvailableConnection()
		if connIdx == -1 {
			// Need to create a new connection
			newConnIdx := len(m.connections)
			conn, err := m.createConnection(newConnIdx, []UserCredential{cred})
			if err != nil {
				return fmt.Errorf("failed to create new connection: %w", err)
			}
			m.connections = append(m.connections, conn)
			connIdx = newConnIdx
		} else {
			// Subscribe on existing connection
			conn := m.connections[connIdx]
			result := m.subscribeUserOnConnection(conn, cred)
			if !result.Success {
				return fmt.Errorf("failed to subscribe user %s: %w", cred.ApiKey, result.Error)
			}
		}

		m.userConnMap[cred.ApiKey] = connIdx
	}

	return nil
}

// UnsubscribeUser unsubscribes a single user from user data stream
func (m *MultiUserDataManager) UnsubscribeUser(apiKey string) error {
	return m.UnsubscribeBatch([]string{apiKey})
}

// UnsubscribeBatch unsubscribes multiple users from user data streams
func (m *MultiUserDataManager) UnsubscribeBatch(apiKeys []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.stopped {
		return errors.New("manager is stopped")
	}

	for _, apiKey := range apiKeys {
		connIdx, exists := m.userConnMap[apiKey]
		if !exists {
			return fmt.Errorf("user %s not subscribed", apiKey)
		}

		conn := m.connections[connIdx]
		if err := m.unsubscribeUserOnConnection(conn, apiKey); err != nil {
			return fmt.Errorf("failed to unsubscribe user %s: %w", apiKey, err)
		}

		delete(m.userConnMap, apiKey)
	}

	return nil
}

// GetConnectionUsers returns the API keys of all users subscribed on a specific connection
// This is useful when handling connection errors to determine which users are affected
func (m *MultiUserDataManager) GetConnectionUsers(connectionID int) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if connectionID < 0 || connectionID >= len(m.connections) {
		return nil, fmt.Errorf("invalid connection ID: %d", connectionID)
	}

	conn := m.connections[connectionID]
	conn.mu.RLock()
	defer conn.mu.RUnlock()

	users := make([]string, 0, len(conn.userSubscriptionMap))
	for apiKey := range conn.userSubscriptionMap {
		users = append(users, apiKey)
	}

	return users, nil
}

// Stop gracefully stops all connections
func (m *MultiUserDataManager) Stop() {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.stopped {
		return
	}

	m.stopped = true
	close(m.stopC)

	// Stop all connections
	for _, conn := range m.connections {
		close(conn.stopC)
	}
}

// Done returns a channel that closes when all connections are terminated
func (m *MultiUserDataManager) Done() <-chan struct{} {
	return m.doneC
}

// findAvailableConnection finds a connection with available subscription capacity
// Returns -1 if no connection available
func (m *MultiUserDataManager) findAvailableConnection() int {
	for i, conn := range m.connections {
		conn.mu.RLock()
		available := conn.activeCount < MaxUsersPerConnection
		conn.mu.RUnlock()
		if available {
			return i
		}
	}
	return -1
}

// monitorConnections monitors all connections and closes doneC when all are done
func (m *MultiUserDataManager) monitorConnections() {
	for _, conn := range m.connections {
		<-conn.doneC
	}
	close(m.doneC)
}

// createConnection creates a new WebSocket connection and subscribes a batch of users
func (m *MultiUserDataManager) createConnection(connID int, batch []UserCredential) (*userConnection, error) {
	cfg := newWsConfig(getWsApiEndpoint())

	// Create WebSocket connection
	wsConn, err := WsGetReadWriteConnection(cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to create WebSocket connection: %w", err)
	}

	conn := &userConnection{
		id:                  connID,
		conn:                wsConn,
		subscriptionMap:     make(map[int64]string),
		userSubscriptionMap: make(map[string]int64),
		activeCount:         0,
		totalCount:          0,
		doneC:               make(chan struct{}),
		stopC:               make(chan struct{}),
	}

	// Subscribe all users in batch
	for _, cred := range batch {
		result := m.subscribeUserOnConnection(conn, cred)

		// Send result to channel
		select {
		case m.subscribeResCh <- subscribeResult{result: result, connID: connID}:
		default:
			// Channel might be closed if called after initialization
		}

		if result.Success {
			m.userConnMap[cred.ApiKey] = connID
		}
	}

	// Start message reading goroutine
	go m.readConnectionMessages(conn)

	return conn, nil
}

// subscribeUserOnConnection subscribes a single user on a specific connection
func (m *MultiUserDataManager) subscribeUserOnConnection(conn *userConnection, cred UserCredential) SubscriptionResult {
	reqID := uuid.New().String()

	// Create subscription request
	reqData := websocket.NewRequestData(
		reqID,
		cred.ApiKey,
		cred.SecretKey,
		m.timeOffset,
		m.keyType,
	)
	subscribeRequest, err := websocket.CreateRequest(
		reqData,
		websocket.UserDataStreamSubscribeSignatureSpotWsApiMethod,
		map[string]interface{}{},
	)
	if err != nil {
		return SubscriptionResult{
			ApiKey:  cred.ApiKey,
			Success: false,
			Error:   fmt.Errorf("failed to create subscription request: %w", err),
		}
	}

	// Send subscription request
	err = conn.conn.WriteMessage(gorilla.TextMessage, subscribeRequest)
	if err != nil {
		return SubscriptionResult{
			ApiKey:  cred.ApiKey,
			Success: false,
			Error:   fmt.Errorf("failed to send subscription request: %w", err),
		}
	}

	// Read subscription response
	_, message, err := conn.conn.ReadMessage()
	if err != nil {
		return SubscriptionResult{
			ApiKey:  cred.ApiKey,
			Success: false,
			Error:   fmt.Errorf("failed to read subscription response: %w", err),
		}
	}

	// Parse subscription response
	var subResp subscriptionResponse
	err = json.Unmarshal(message, &subResp)
	if err != nil {
		return SubscriptionResult{
			ApiKey:  cred.ApiKey,
			Success: false,
			Error:   fmt.Errorf("failed to parse subscription response: %w", err),
		}
	}

	// Check if subscription was successful
	if subResp.Status != 200 {
		errMsg := "unknown error"
		if subResp.Error != nil {
			errMsg = subResp.Error.Msg
		}
		return SubscriptionResult{
			ApiKey:  cred.ApiKey,
			Success: false,
			Error:   fmt.Errorf("subscription failed with status %d: %s", subResp.Status, errMsg),
		}
	}

	// Record successful subscription
	conn.mu.Lock()
	conn.subscriptionMap[subResp.Result.SubscriptionID] = cred.ApiKey
	conn.userSubscriptionMap[cred.ApiKey] = subResp.Result.SubscriptionID
	conn.activeCount++
	conn.totalCount++
	conn.mu.Unlock()

	return SubscriptionResult{
		ApiKey:         cred.ApiKey,
		Success:        true,
		Error:          nil,
		SubscriptionID: subResp.Result.SubscriptionID,
	}
}

// unsubscribeUserOnConnection unsubscribes a single user from a specific connection
func (m *MultiUserDataManager) unsubscribeUserOnConnection(conn *userConnection, apiKey string) error {
	conn.mu.Lock()
	subscriptionID, exists := conn.userSubscriptionMap[apiKey]
	if !exists {
		conn.mu.Unlock()
		return fmt.Errorf("user %s not found on connection %d", apiKey, conn.id)
	}
	conn.mu.Unlock()

	// Create unsubscribe request
	reqID := uuid.New().String()
	unsubscribeRequest := map[string]interface{}{
		"id":     reqID,
		"method": "userDataStream.unsubscribe.signature",
		"params": map[string]interface{}{
			"subscriptionId": subscriptionID,
		},
	}

	requestBytes, err := json.Marshal(unsubscribeRequest)
	if err != nil {
		return fmt.Errorf("failed to marshal unsubscribe request: %w", err)
	}

	// Send unsubscribe request
	err = conn.conn.WriteMessage(gorilla.TextMessage, requestBytes)
	if err != nil {
		return fmt.Errorf("failed to send unsubscribe request: %w", err)
	}

	// Update connection state
	conn.mu.Lock()
	delete(conn.subscriptionMap, subscriptionID)
	delete(conn.userSubscriptionMap, apiKey)
	conn.activeCount--
	conn.mu.Unlock()

	return nil
}

// readConnectionMessages reads and routes messages from a WebSocket connection
func (m *MultiUserDataManager) readConnectionMessages(conn *userConnection) {
	defer close(conn.doneC)
	defer conn.conn.Close()

	for {
		select {
		case <-m.stopC:
			return
		case <-conn.stopC:
			return
		default:
			_, message, err := conn.conn.ReadMessage()
			if err != nil {
				select {
				case <-m.stopC:
					return
				case <-conn.stopC:
					return
				default:
					m.errHandler(&ConnectionError{
						ConnectionID: conn.id,
						ErrorType:    ConnectionErrorTypeRead,
						Err:          err,
					})
					return
				}
			}

			// Try to parse as user data event
			j, err := newJSON(message)
			if err != nil {
				select {
				case <-m.stopC:
					continue
				case <-conn.stopC:
					continue
				default:
					m.errHandler(&ConnectionError{
						ConnectionID: conn.id,
						ErrorType:    ConnectionErrorTypeGeneral,
						Err:          err,
					})
					continue
				}
			}

			// Skip subscription confirmation messages
			if j.Get("id").MustString() != "" && j.Get("status").MustInt() == 200 {
				continue
			}

			// Determine the actual event payload
			payload := message

			// Try unwrap { event: {...} }
			if ev, ok := j.CheckGet("event"); ok {
				if m, mErr := ev.Map(); mErr == nil {
					if raw, encErr := json.Marshal(m); encErr == nil {
						payload = raw
					}
				}
			}

			// Try unwrap { result: {...} }
			if res, ok := j.CheckGet("result"); ok {
				if m, mErr := res.Map(); mErr == nil {
					if raw, encErr := json.Marshal(m); encErr == nil {
						payload = raw
					}
				}
			}

			// Try unwrap { data: {...} }
			if string(payload) == string(message) {
				if data, ok := j.CheckGet("data"); ok {
					if m, mErr := data.Map(); mErr == nil {
						if raw, encErr := json.Marshal(m); encErr == nil {
							payload = raw
						}
					}
				}
			}

			// Parse user data event
			event := new(WsUserDataEvent)
			if err = json.Unmarshal(payload, event); err != nil {
				select {
				case <-m.stopC:
					continue
				case <-conn.stopC:
					continue
				default:
					m.errHandler(&ConnectionError{
						ConnectionID: conn.id,
						ErrorType:    ConnectionErrorTypeGeneral,
						Err:          err,
					})
					continue
				}
			}

			// Determine event type and populate nested structures
			jj, _ := newJSON(payload)
			evtType := UserDataEventType(jj.Get("e").MustString())
			event.Event = evtType
			event.Time = jj.Get("E").MustInt64()

			switch evtType {
			case UserDataEventTypeOutboundAccountPosition:
				if err = json.Unmarshal(payload, &event.AccountUpdate); err != nil {
					m.errHandler(&ConnectionError{
						ConnectionID: conn.id,
						ErrorType:    ConnectionErrorTypeGeneral,
						Err:          err,
					})
					continue
				}
			case UserDataEventTypeBalanceUpdate:
				if err = json.Unmarshal(payload, &event.BalanceUpdate); err != nil {
					m.errHandler(&ConnectionError{
						ConnectionID: conn.id,
						ErrorType:    ConnectionErrorTypeGeneral,
						Err:          err,
					})
					continue
				}
			case UserDataEventTypeExecutionReport:
				if err = json.Unmarshal(payload, &event.OrderUpdate); err != nil {
					m.errHandler(&ConnectionError{
						ConnectionID: conn.id,
						ErrorType:    ConnectionErrorTypeGeneral,
						Err:          err,
					})
					continue
				}
			case UserDataEventTypeListStatus:
				if err = json.Unmarshal(payload, &event.OCOUpdate); err != nil {
					m.errHandler(&ConnectionError{
						ConnectionID: conn.id,
						ErrorType:    ConnectionErrorTypeGeneral,
						Err:          err,
					})
					continue
				}
			}

			// Determine which user this event belongs to
			subscriptionID := j.Get("subscriptionId").MustInt64()
			if subscriptionID == 0 {
				subscriptionID = jj.Get("subscriptionId").MustInt64()
			}

			if subscriptionID != 0 {
				conn.mu.RLock()
				apiKey, ok := conn.subscriptionMap[subscriptionID]
				conn.mu.RUnlock()

				if ok {
					m.handler(apiKey, event)
				} else {
					m.errHandler(&ConnectionError{
						ConnectionID: conn.id,
						ErrorType:    ConnectionErrorTypeGeneral,
						Err:          fmt.Errorf("received event for unknown subscriptionId: %d", subscriptionID),
					})
				}
			} else {
				m.errHandler(&ConnectionError{
					ConnectionID: conn.id,
					ErrorType:    ConnectionErrorTypeGeneral,
					Err:          errors.New("received user data event without subscriptionId"),
				})
			}
		}
	}
}
