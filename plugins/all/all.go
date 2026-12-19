// Package all links every built-in plugin into the binary.
package all

import (
	_ "github.com/a-jay98/sealpost/plugins/reporter/statusfile"
	_ "github.com/a-jay98/sealpost/plugins/reporter/telegram"
	_ "github.com/a-jay98/sealpost/plugins/sink/local"
	_ "github.com/a-jay98/sealpost/plugins/sink/telegram"
	_ "github.com/a-jay98/sealpost/plugins/source/spool"
)
