package main

import (
	"context"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func newInventoryTestDB(t *testing.T) (*gorm.DB, sqlmock.Sqlmock) {
	t.Helper()

	sqlDB, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("create SQL mock: %v", err)
	}
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: sqlDB}), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		_ = sqlDB.Close()
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() {
		mock.ExpectClose()
		if err := sqlDB.Close(); err != nil {
			t.Errorf("close test database: %v", err)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Errorf("unmet SQL expectations: %v", err)
		}
	})
	return db, mock
}

func expectDecisionLookup(mock sqlmock.Sqlmock, orderID string, existingStatus string) {
	rows := sqlmock.NewRows([]string{"order_id", "product_id", "quantity", "status"})
	if existingStatus != "" {
		rows.AddRow(orderID, defaultProductID, 3, existingStatus)
	}
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT * FROM "inventory_decisions" WHERE order_id = $1 ORDER BY "inventory_decisions"."order_id" LIMIT $2`)).
		WithArgs(orderID, 1).
		WillReturnRows(rows)
}

func TestProcessOrderInventoryDecisions(t *testing.T) {
	tests := []struct {
		name        string
		productID   string
		quantity    int32
		want        string
		rowsUpdated int64
		shouldCheck bool
	}{
		{name: "approves exact available stock", productID: defaultProductID, quantity: 10, want: inventoryApproved, rowsUpdated: 1, shouldCheck: true},
		{name: "rejects insufficient stock", productID: defaultProductID, quantity: 11, want: inventoryRejected, shouldCheck: true},
		{name: "rejects unknown product", productID: "unknown", quantity: 1, want: inventoryRejected, shouldCheck: true},
		{name: "rejects invalid quantity", productID: defaultProductID, quantity: 0, want: inventoryRejected},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock := newInventoryTestDB(t)
			event := OrderCreatedEvent{
				OrderId:   "ORD-1",
				ProductId: tt.productID,
				Quantity:  tt.quantity,
			}

			mock.ExpectBegin()
			expectDecisionLookup(mock, event.OrderId, "")
			if tt.shouldCheck {
				mock.ExpectExec(regexp.QuoteMeta(`UPDATE "inventory_products" SET "stock"=stock - $1 WHERE product_id = $2 AND stock >= $3`)).
					WithArgs(tt.quantity, tt.productID, tt.quantity).
					WillReturnResult(sqlmock.NewResult(0, tt.rowsUpdated))
			}
			mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO "inventory_decisions" ("order_id","product_id","quantity","status") VALUES ($1,$2,$3,$4)`)).
				WithArgs(event.OrderId, event.ProductId, event.Quantity, tt.want).
				WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectCommit()

			got, err := processOrder(context.Background(), db, event)
			if err != nil {
				t.Fatalf("processOrder returned error: %v", err)
			}
			if got != tt.want {
				t.Fatalf("processOrder status = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestProcessOrderIsIdempotent(t *testing.T) {
	db, mock := newInventoryTestDB(t)
	mock.ExpectBegin()
	expectDecisionLookup(mock, "ORD-1", inventoryApproved)
	mock.ExpectCommit()

	status, err := processOrder(context.Background(), db, OrderCreatedEvent{
		OrderId:   "ORD-1",
		ProductId: defaultProductID,
		Quantity:  3,
	})
	if err != nil {
		t.Fatalf("processOrder returned error: %v", err)
	}
	if status != inventoryApproved {
		t.Fatalf("status = %q, want %q", status, inventoryApproved)
	}
}

func TestInitialStock(t *testing.T) {
	t.Setenv("INITIAL_PRODUCT_STOCK", "")
	if got, err := initialStock(); err != nil || got != defaultStock {
		t.Fatalf("initialStock() = %d, %v; want %d, nil", got, err, defaultStock)
	}

	t.Setenv("INITIAL_PRODUCT_STOCK", "23")
	if got, err := initialStock(); err != nil || got != 23 {
		t.Fatalf("initialStock() = %d, %v; want 23, nil", got, err)
	}

	for _, value := range []string{"-1", "invalid"} {
		t.Setenv("INITIAL_PRODUCT_STOCK", value)
		if _, err := initialStock(); err == nil {
			t.Errorf("initialStock() accepted invalid value %q", value)
		}
	}
}
