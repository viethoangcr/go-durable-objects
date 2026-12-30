// Package editor embeds the browser client of the document actor.
package editor

import "embed"

// Files holds the editor's embedded browser assets.
//
//go:embed index.html *.js editor.css
var Files embed.FS
