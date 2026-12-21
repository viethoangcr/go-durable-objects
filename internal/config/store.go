package config

import "os"

// StoreOptions holds provider-specific endpoint and credential settings shared
// by both cmd/godo and cmd/doctl.
type StoreOptions struct {
	Scheme             string
	Bucket             string
	Prefix             string
	Endpoint           string
	Region             string
	Account            string
	AccessKeyID        string
	SecretAccessKey    string
	SessionToken       string
	BearerToken        string
	VirtualHostedStyle bool
}

// LoadStore resolves provider-specific endpoint and credential environment
// variables for bucket.
func LoadStore(bucket Bucket) StoreOptions {
	return loadStore(bucket, os.Getenv)
}

func loadStore(bucket Bucket, getenv func(string) string) StoreOptions {
	opts := StoreOptions{
		Scheme: bucket.Scheme,
		Bucket: bucket.Name,
		Prefix: bucket.Prefix,
	}
	switch bucket.Scheme {
	case "s3":
		opts.Endpoint = getenv("AWS_ENDPOINT_URL_S3")
		if opts.Endpoint == "" {
			opts.Endpoint = getenv("AWS_ENDPOINT_URL")
		}
		opts.Region = getenv("AWS_REGION")
		opts.AccessKeyID = getenv("AWS_ACCESS_KEY_ID")
		opts.SecretAccessKey = getenv("AWS_SECRET_ACCESS_KEY")
		opts.SessionToken = getenv("AWS_SESSION_TOKEN")
		vhost := getenv("AWS_VIRTUAL_HOSTED_STYLE_REQUEST")
		opts.VirtualHostedStyle = vhost == "true" || vhost == "1"
	case "az":
		opts.Endpoint = getenv("AZURE_STORAGE_SERVICE_ENDPOINT")
		opts.Account = getenv("AZURE_STORAGE_ACCOUNT")
		opts.SecretAccessKey = getenv("AZURE_STORAGE_KEY")
		opts.BearerToken = getenv("AZURE_STORAGE_TOKEN")
	default:
		opts.Endpoint = getenv("R2_ENDPOINT")
		opts.AccessKeyID = getenv("R2_ACCESS_KEY_ID")
		opts.SecretAccessKey = getenv("R2_SECRET_ACCESS_KEY")
	}
	return opts
}

func storeSettingDocs() []SettingDoc {
	return docsFor("Storage Provider",
		SettingDoc{
			Name:        "BUCKET_URL",
			Default:     "(required)",
			Range:       "r2://, s3://, az://",
			DurableOnly: true,
			Meaning:     "Exclusive cluster bucket and optional prefix (godo appends v1/ automatically).",
			Tuning:      "Never share one prefix across independent clusters. Use a short prefix to leave room for actor keys.",
		},
		SettingDoc{Name: "R2_ENDPOINT", Default: "(unset)", Range: "HTTPS URL", Meaning: "Cloudflare R2 S3-compatible endpoint URL (r2:// buckets).", Tuning: "Required when BUCKET_URL uses the r2:// scheme."},
		SettingDoc{Name: "R2_ACCESS_KEY_ID", Default: "(unset)", Range: "string", Meaning: "Cloudflare R2 access key ID.", Tuning: "Scope to the single bucket used by this cluster."},
		SettingDoc{Name: "R2_SECRET_ACCESS_KEY", Default: "(unset)", Range: "string", Meaning: "Cloudflare R2 secret access key.", Tuning: "Inject via Secret; never log or bake into images."},
		SettingDoc{Name: "AWS_REGION", Default: "(unset)", Range: "region name", Meaning: "AWS region for S3 requests (s3:// buckets).", Tuning: "Match the compute cluster region to minimize PUT/GET RTT and egress."},
		SettingDoc{Name: "AWS_ENDPOINT_URL_S3", Default: "(unset)", Range: "HTTP(S) URL", Meaning: "Optional custom S3 endpoint override (preferred over AWS_ENDPOINT_URL).", Tuning: "Set for S3-compatible stores or local emulators such as gos3mock/MinIO."},
		SettingDoc{Name: "AWS_ENDPOINT_URL", Default: "(unset)", Range: "HTTP(S) URL", Meaning: "Fallback custom S3 endpoint when AWS_ENDPOINT_URL_S3 is unset.", Tuning: "Prefer AWS_ENDPOINT_URL_S3 when targeting S3 specifically."},
		SettingDoc{Name: "AWS_ACCESS_KEY_ID", Default: "(unset)", Range: "string", Meaning: "AWS S3 access key ID.", Tuning: "Prefer short-lived credentials or IRSA where supported."},
		SettingDoc{Name: "AWS_SECRET_ACCESS_KEY", Default: "(unset)", Range: "string", Meaning: "AWS S3 secret access key.", Tuning: "Inject via Secret; never log or bake into images."},
		SettingDoc{Name: "AWS_SESSION_TOKEN", Default: "(unset)", Range: "string", Meaning: "Optional AWS STS session token for temporary credentials.", Tuning: "Set alongside temporary AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY."},
		SettingDoc{Name: "AWS_VIRTUAL_HOSTED_STYLE_REQUEST", Default: "0", Range: "0 | 1 | true", Meaning: "Use virtual-hosted-style S3 URLs instead of path-style.", Tuning: "Leave off for emulators and IP endpoints; enable if your S3 gateway requires it."},
		SettingDoc{Name: "AZURE_STORAGE_ACCOUNT", Default: "(unset)", Range: "account name", Meaning: "Azure Blob Storage account name (az:// containers).", Tuning: "Required when BUCKET_URL uses the az:// scheme."},
		SettingDoc{Name: "AZURE_STORAGE_SERVICE_ENDPOINT", Default: "(unset)", Range: "HTTP(S) URL", Meaning: "Optional Azure Blob endpoint override.", Tuning: "Set for Azurite or private endpoints; omit for public Azure Blob."},
		SettingDoc{Name: "AZURE_STORAGE_KEY", Default: "(unset)", Range: "string", Meaning: "Azure Blob shared key credential.", Tuning: "Use AZURE_STORAGE_TOKEN instead when authenticating with bearer tokens."},
		SettingDoc{Name: "AZURE_STORAGE_TOKEN", Default: "(unset)", Range: "string", Meaning: "Optional Azure Blob bearer token credential.", Tuning: "Alternative to AZURE_STORAGE_KEY for federated/token auth."},
	)
}
