package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"request-publisher/app"
	"request-publisher/config"
	"syscall"
	"time"
)

var a *app.App

func main() {

	cfg, err := config.Load("../resources", "application")
	if err != nil {
		panic(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for i := 1; i <= 5; i++ {
		a, err = app.New(ctx, cfg)
		if err == nil {
			break
		}
		fmt.Printf("starting app failed : %v\n", err)
		fmt.Println("retrying in 5 seconds...")
		time.Sleep(5 * time.Second)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "could not start application: %v\n", err)
		os.Exit(1)
	}

	if err := a.DBRepo.PrintAllTables(ctx); err != nil {
		fmt.Println("Erro ao mostrar tabelas:", err)
	}
	//time.Sleep(10 * time.Second)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigCh
		a.Shutdown()
		cancel()
	}()

	if err := a.Run(ctx); err != nil {
		if err != context.Canceled {
			println("error:", err.Error())
			os.Exit(1)
		}
	}

	// wait for final flush of log
	time.Sleep(200 * time.Millisecond)
}
