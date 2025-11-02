package db

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	_ "github.com/sijms/go-ora/v2"
)

func Connect(
	host string,
	port int,
	service, user, pass string,
	maxOpen, maxIdle int,
	connMaxLifetime, pingTimeout time.Duration,
) (*sql.DB, error) {
	dsn := fmt.Sprintf("oracle://%s:%s@%s:%d/%s", user, pass, host, port, service)
	db, err := sql.Open("oracle", dsn)
	if err != nil {
		return nil, fmt.Errorf("sql open: %w", err)
	}

	db.SetMaxOpenConns(maxOpen)
	db.SetMaxIdleConns(maxIdle)
	db.SetConnMaxLifetime(connMaxLifetime)

	ctx, cancel := context.WithTimeout(context.Background(), pingTimeout)
	defer cancel()

	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("ping: %w", err)
	}

	return db, nil
}
