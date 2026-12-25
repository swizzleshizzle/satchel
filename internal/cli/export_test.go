package cli

import "satchel/internal/config"

// FailSave makes init's last step return err until the returned func is called.
func FailSave(err error) (restore func()) {
	saveConfig = func(string, config.Config) error { return err }
	return func() { saveConfig = config.Save }
}

var (
	RunList       = runList
	RunCheck      = runCheck
	RunDebugIndex = runDebugIndex
	PrintStorage  = printStorage
	PrintablePath = printablePath
)
