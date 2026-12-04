//go:build !newlib

package main

import client "github.com/transactrx/nats-service/pkg/nats-service-client"

func options(bool) *client.StreamOptions { return nil }

func final(*client.StreamResult, map[string]any) {}
