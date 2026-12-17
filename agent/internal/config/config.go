// Package config provides configuration loading and management for the Cefiro Storage agent.
//
// # Configuration Priority
//
// Configuration values are loaded in the following order (lowest to highest priority):
//
//  1. Default values (config_defaults.go)
//  2. Environment variables (AGENT_* prefix)
//
// No configuration file is read.
//
// # Environment Variables
//
// All configuration keys can be overridden using environment variables with the
// AGENT_ prefix. Nested configuration keys use underscores in place of dots:
//
//	api.client_id        -> AGENT_API_CLIENT_ID
//	api.http.scheme      -> AGENT_API_HTTP_SCHEME
//	discovery.full_scan_interval -> AGENT_DISCOVERY_FULL_SCAN_INTERVAL
//
// # Usage
//
// To load the configuration:
//
//	cfg, err := config.LoadConfig()
//	if err != nil {
//	    log.Fatalf("Failed to load config: %v", err)
//	}
//
// LoadConfig validates every value: an invalid one is a startup error naming
// its AGENT_* variable, and nothing is clamped. The variables, their defaults
// and their rules are the table in docs/specs/agent-connection.md
// (Configuration surface).
package config
