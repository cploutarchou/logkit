package main

import (
	"context"

	"github.com/cploutarchou/logkit"
)

// Example showing TextFormatter with and without colors.
func main() {
	// Colorized
	loggerColor := logkit.New().
		Hook(logkit.NewConsoleHook(logkit.NewTextFormatter())).
		Build()

	loggerColor.Info(context.Background(), "colorized text output", logkit.Fields{"user": "42", "mode": "color"})

	// No colors
	tf := logkit.NewTextFormatter()
	tf.Color = false
	loggerNoColor := logkit.New().
		Hook(logkit.NewConsoleHook(tf)).
		Build()

	loggerNoColor.Info(context.Background(), "plain text output", logkit.Fields{"user": "42", "mode": "plain"})
}
