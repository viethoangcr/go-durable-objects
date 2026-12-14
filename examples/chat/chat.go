// Package chat embeds the browser example served by godo.
package chat

import "embed"

// Files contains only the public client assets.
//
//go:embed *.html *.css *.js *.svg
var Files embed.FS
