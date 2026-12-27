package main

import "os"

// Preserve existing socket path handling on Windows.
func lockMetricsSocket(string) (*os.File, error) { return nil, nil }
func metricsSocketIdentity(os.FileInfo) string   { return "" }
