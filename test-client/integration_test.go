package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/url"
	"os"
	"testing"
	"time"

	pb "amazon-saga-go/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	integrationPending  = "PENDING"
	integrationRejected = "REJECTED"
)

func TestOrderSagaIntegration(t *testing.T) {
	if os.Getenv("RUN_INTEGRATION_TESTS") != "1" {
		t.Skip("set RUN_INTEGRATION_TESTS=1 to run against live services")
	}

	grpcAddr := os.Getenv("ORDER_GRPC_ADDR")
	if grpcAddr == "" {
		grpcAddr = "127.0.0.1:50051"
	}
	httpURL := os.Getenv("ORDER_HTTP_URL")
	if httpURL == "" {
		httpURL = "http://127.0.0.1:8080"
	}

	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("create gRPC client: %v", err)
	}
	defer conn.Close()

	keyBytes := make([]byte, 16)
	if _, err := rand.Read(keyBytes); err != nil {
		t.Fatalf("generate idempotency key: %v", err)
	}
	idempotencyKey := hex.EncodeToString(keyBytes)
	createCtx, cancelCreate := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelCreate()
	request := &pb.CreateOrderRequest{
		CustomerId: "integration-test",
		ProductId:  "integration-product-does-not-exist",
		Quantity:   1,
		Price:      1,
	}
	createCtx = metadata.AppendToOutgoingContext(createCtx, "idempotency-key", idempotencyKey)
	clientGRPC := pb.NewOrderAPIClient(conn)
	created, err := clientGRPC.CreateOrder(createCtx, request)
	if err != nil {
		t.Fatalf("create integration order: %v", err)
	}
	if created.Status != integrationPending {
		t.Fatalf("initial status = %q, want %q", created.Status, integrationPending)
	}
	replayed, err := clientGRPC.CreateOrder(createCtx, request)
	if err != nil {
		t.Fatalf("retry integration order: %v", err)
	}
	if replayed.OrderId != created.OrderId {
		t.Fatalf("retry returned order %s, want original order %s", replayed.OrderId, created.OrderId)
	}

	conflictingRequest := &pb.CreateOrderRequest{
		CustomerId: request.CustomerId,
		ProductId:  request.ProductId,
		Quantity:   request.Quantity + 1,
		Price:      request.Price,
	}
	if _, err := clientGRPC.CreateOrder(createCtx, conflictingRequest); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("same key with different request returned %v, want AlreadyExists", err)
	}

	client := &http.Client{Timeout: 3 * time.Second}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		requestCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		request, err := http.NewRequestWithContext(requestCtx, http.MethodGet, httpURL+"/orders/"+url.PathEscape(created.OrderId), nil)
		if err != nil {
			cancel()
			t.Fatalf("create status request: %v", err)
		}
		response, requestErr := client.Do(request)
		if requestErr == nil {
			var order struct {
				Status string `json:"status"`
			}
			decodeErr := json.NewDecoder(response.Body).Decode(&order)
			_ = response.Body.Close()
			cancel()
			if response.StatusCode != http.StatusOK {
				t.Fatalf("status endpoint returned %s", response.Status)
			}
			if decodeErr != nil {
				t.Fatalf("decode order status: %v", decodeErr)
			}
			switch order.Status {
			case integrationRejected:
				return
			case integrationPending:
			default:
				t.Fatalf("final status = %q, want %q", order.Status, integrationRejected)
			}
		} else {
			cancel()
		}

		time.Sleep(250 * time.Millisecond)
	}
	t.Fatalf("order %s did not reach %s before timeout", created.OrderId, integrationRejected)
}
