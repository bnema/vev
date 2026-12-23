package daemon

import "bnema.dev/libnefer/mux/layout"

// paneMetrics sizes the pane layout in terminal cells, with one-cell dividers
// and title bars.
var paneMetrics = layout.Metrics{MinWidth: 20, MinHeight: 2, Gap: 1, TitleHeight: 1}
