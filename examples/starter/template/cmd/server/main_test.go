package main

import "testing"

func TestLoadConfig(t *testing.T) {
	t.Setenv("BUCKET_URL", "")
	if cfg, err := loadConfig(t.Context(), true); err != nil || !cfg.Volatile {
		t.Fatalf("local config = %v, %v", cfg, err)
	}
	if _, err := loadConfig(t.Context(), false); err == nil {
		t.Fatal("durable mode started without BUCKET_URL")
	}

	t.Setenv("BUCKET_URL", "s3://bucket/starter-app")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("CACHE_DIR", "/data/cache")
	t.Setenv("POD_IP", "")
	cfg, err := loadConfig(t.Context(), false)
	if err != nil || cfg.Volatile || cfg.Cluster.Enabled || cfg.Actor.Dir != "/data/cache" {
		t.Fatalf("single-replica config = %v, %v", cfg, err)
	}
	t.Setenv("POD_IP", "10.0.0.7")
	cfg, err = loadConfig(t.Context(), false)
	if err != nil || !cfg.Cluster.Enabled || cfg.Cluster.AdvertiseAddr != "10.0.0.7:7000" {
		t.Fatalf("cluster config = %v, %v", cfg, err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("POD_IP", "invalid")
	if _, err := loadConfig(t.Context(), false); err == nil {
		t.Fatal("accepted an invalid POD_IP")
	}
}
