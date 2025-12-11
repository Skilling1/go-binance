package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/adshao/go-binance/v2"
)

func main() {
	// Note: For this example to work, you need multiple API keys with appropriate permissions
	// Set environment variables like:
	// BINANCE_APIKEY_1, BINANCE_SECRET_1
	// BINANCE_APIKEY_2, BINANCE_SECRET_2
	// etc.

	// Example: Use 2 API keys
	credentials := []binance.UserCredential{
		{
			ApiKey:    os.Getenv("BINANCE_APIKEY_1"),
			SecretKey: os.Getenv("BINANCE_SECRET_1"),
			KeyType:   "HMAC", // or "RSA", "ED25519"
		},
		{
			ApiKey:    os.Getenv("BINANCE_APIKEY_2"),
			SecretKey: os.Getenv("BINANCE_SECRET_2"),
			KeyType:   "HMAC",
		},
	}

	// Validate credentials
	if credentials[0].ApiKey == "" || credentials[0].SecretKey == "" {
		log.Fatal("Please set BINANCE_APIKEY_1 and BINANCE_SECRET_1 environment variables")
	}

	// Optional: use testnet
	useTestnet := os.Getenv("BINANCE_TESTNET") == "true"
	if useTestnet {
		binance.UseTestnet = true
		fmt.Println("🧪 Running in TESTNET mode")
	}

	fmt.Println("Starting multi-user WebSocket data stream subscription...")
	fmt.Printf("Subscribing %d users\n", len(credentials))

	// Event handler - receives events from all subscribed users
	eventHandler := func(event *binance.WsMultiUserDataEvent) {
		fmt.Printf("\n[%s] Event received (type: %s)\n", event.ApiKey, event.Event)

		switch event.Event {
		case binance.UserDataEventTypeOutboundAccountPosition:
			fmt.Printf("  Account Update: Time=%d\n", event.AccountUpdate.AccountUpdateTime)
			fmt.Printf("  Balances: %d\n", len(event.AccountUpdate.WsAccountUpdates))

		case binance.UserDataEventTypeBalanceUpdate:
			fmt.Printf("  Balance Update: Asset=%s, Change=%s, Time=%d\n",
				event.BalanceUpdate.Asset,
				event.BalanceUpdate.Change,
				event.BalanceUpdate.TransactionTime)

		case binance.UserDataEventTypeExecutionReport:
			fmt.Printf("  Order Update: Symbol=%s, ClientOrderId=%s, Status=%s\n",
				event.OrderUpdate.Symbol,
				event.OrderUpdate.ClientOrderId,
				event.OrderUpdate.Status)
			fmt.Printf("    Side=%s, Type=%s, Price=%s, Quantity=%s\n",
				event.OrderUpdate.Side,
				event.OrderUpdate.Type,
				event.OrderUpdate.Price,
				event.OrderUpdate.Volume)

		case binance.UserDataEventTypeListStatus:
			fmt.Printf("  OCO Update: Symbol=%s, Status=%s\n",
				event.OCOUpdate.Symbol,
				event.OCOUpdate.ListOrderStatus)

		default:
			fmt.Printf("  Unknown event type: %s\n", event.Event)
		}
	}

	// Error handler
	errorHandler := func(err error) {
		fmt.Printf("❌ WebSocket Error: %v\n", err)
		// Note: When approaching subscription limits, check manager.GetLimits()
		// to monitor usage and create a new manager instance if needed
	}

	// Create multi-user manager
	manager, subscriptionErrors, err := binance.WsMultiUserDataServeSignature(
		credentials,
		0, // timeOffset - usually 0, but can adjust for server time differences
		eventHandler,
		errorHandler,
	)

	if err != nil {
		log.Fatalf("Failed to start WebSocket: %v", err)
	}

	// Check subscription results
	fmt.Println("\nSubscription Results:")
	for apiKey, err := range subscriptionErrors {
		if err != nil {
			fmt.Printf("  ❌ %s: %v\n", apiKey, err)
		} else {
			fmt.Printf("  ✅ %s: Success\n", apiKey)
		}
	}

	// Print initial subscription count and limits
	current, lifetime := manager.GetSubscriptionCount()
	fmt.Printf("\nActive Subscriptions: %d (Lifetime: %d)\n", current, lifetime)

	// Show subscription limits (new API)
	limits := manager.GetLimits()
	fmt.Printf("Subscription Limits:\n")
	fmt.Printf("  Current: %d / %d (%.1f%% used)\n",
		limits.CurrentCount, limits.MaxConcurrent,
		float64(limits.CurrentCount)/float64(limits.MaxConcurrent)*100)
	fmt.Printf("  Lifetime: %d / %d (%.1f%% used)\n",
		limits.LifetimeCount, limits.MaxLifetime,
		float64(limits.LifetimeCount)/float64(limits.MaxLifetime)*100)
	pendingSubs, pendingUnsubs := manager.GetPendingCount()
	fmt.Printf("  Confirmed: %d, Pending Subs: %d, Pending Unsubs: %d\n",
		manager.GetConfirmedCount(), pendingSubs, pendingUnsubs)

	// Example: Dynamically add more subscriptions (if needed)
	// After a few seconds, add another user
	go func() {
		time.Sleep(10 * time.Second)
		fmt.Println("\n📝 Attempting to add another subscription...")

		newCredentials := []binance.UserCredential{
			{
				ApiKey:    os.Getenv("BINANCE_APIKEY_3"),
				SecretKey: os.Getenv("BINANCE_SECRET_3"),
				KeyType:   "HMAC",
			},
		}

		if newCredentials[0].ApiKey != "" {
			errors := manager.Subscribe(newCredentials)
			for apiKey, err := range errors {
				if err != nil {
					fmt.Printf("  ❌ Failed to subscribe %s: %v\n", apiKey, err)
				} else {
					fmt.Printf("  ✅ Successfully subscribed %s\n", apiKey)
				}
			}
			current, lifetime := manager.GetSubscriptionCount()
			fmt.Printf("  Updated Subscriptions: %d (Lifetime: %d)\n", current, lifetime)
		}
	}()

	// Example: Query subscribed keys and check subscription status (new API)
	go func() {
		time.Sleep(15 * time.Second)
		keys := manager.GetSubscribedKeys()
		fmt.Printf("\n📋 Currently subscribed keys: %v\n", keys)

		// Check if specific key is subscribed (new IsSubscribed API)
		if len(credentials) > 0 {
			isSubscribed := manager.IsSubscribed(credentials[0].ApiKey)
			fmt.Printf("📌 Is %s subscribed? %v\n", credentials[0].ApiKey, isSubscribed)
		}
	}()

	// Example: Remove a subscription after 20 seconds
	go func() {
		time.Sleep(20 * time.Second)
		if len(credentials) > 0 {
			fmt.Printf("\n🔌 Removing subscription for %s...\n", credentials[0].ApiKey)
			errors := manager.Unsubscribe([]string{credentials[0].ApiKey})
			for apiKey, err := range errors {
				if err != nil {
					fmt.Printf("  ❌ Failed to unsubscribe %s: %v\n", apiKey, err)
				} else {
					fmt.Printf("  ✅ Successfully unsubscribed %s\n", apiKey)
				}
			}
			current, lifetime := manager.GetSubscriptionCount()
			fmt.Printf("  Updated Subscriptions: %d (Lifetime: %d)\n", current, lifetime)
		}
	}()

	// Wait for interrupt signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	fmt.Println("\n⏳ Listening for WebSocket events... (Press Ctrl+C to exit)")
	fmt.Println("Events from all subscribed users will appear above\n")

	<-sigCh
	fmt.Println("\n\n🛑 Shutting down...")

	// Gracefully close
	if err := manager.Close(); err != nil {
		log.Printf("Error closing manager: %v", err)
	}

	// Show close reason (new API)
	closeReason := manager.GetCloseReason()
	if closeReason != nil {
		fmt.Printf("📊 Connection closed:\n")
		fmt.Printf("  Message: %s\n", closeReason.Message)
		fmt.Printf("  Graceful: %v\n", closeReason.IsGraceful)
		if closeReason.Err != nil {
			fmt.Printf("  Error: %v\n", closeReason.Err)
		}
	}

	fmt.Println("✅ Closed WebSocket connection")
}
