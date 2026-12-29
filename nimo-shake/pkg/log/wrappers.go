package log

// Package-level convenience wrappers mirroring the legacy log4go API so that
// existing `LOG.Infof(...)`-style call sites keep working with the zap logger.
// They delegate to the package-level Logger installed by New.

func Debugf(format string, args ...any)    { Logger.Debugf(format, args...) }
func Infof(format string, args ...any)     { Logger.Infof(format, args...) }
func Warnf(format string, args ...any)     { Logger.Warnf(format, args...) }
func Errorf(format string, args ...any)    { Logger.Errorf(format, args...) }
func Criticalf(format string, args ...any) { Logger.Criticalf(format, args...) }
func Fatalf(format string, args ...any)    { Logger.Fatalf(format, args...) }
func Panicf(format string, args ...any)    { Logger.Panicf(format, args...) }
func Crashf(format string, args ...any)    { Logger.Crashf(format, args...) }

func Debug(format string, args ...any)    { Logger.Debug(format, args...) }
func Info(format string, args ...any)     { Logger.Info(format, args...) }
func Warn(format string, args ...any)     { Logger.Warn(format, args...) }
func Error(format string, args ...any)    { Logger.Error(format, args...) }
func Critical(format string, args ...any) { Logger.Critical(format, args...) }
func Crash(args ...any)                   { Logger.Crash(args...) }

func Printf(format string, args ...any) { Logger.Printf(format, args...) }
func Print(args ...any)                 { Logger.Print(args...) }
func Println(args ...any)               { Logger.Println(args...) }

func Sync() error  { return Logger.Sync() }
func Close() error { return Logger.Close() }
