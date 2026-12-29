package main

import (
	"context"
	"flag"
	"os"

	"github.com/HeRedBo/go-mq-consumer/internal/app"
)

func main() {
	configPath := flag.String("config", "configs/config.yaml", "path to config file")
	flag.Parse()

	if err := app.Run(context.Background(), *configPath, os.Stdout, os.Stderr); err != nil {
		os.Exit(1)
	}
}
