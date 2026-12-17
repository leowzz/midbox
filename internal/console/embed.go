package console

import "embed"

// DistFS embeds the compiled React 19 console assets built into internal/console/dist.
//
//go:embed all:dist
var DistFS embed.FS
