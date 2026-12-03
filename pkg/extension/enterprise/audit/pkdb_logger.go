package audit

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/pingcap/errors"
	"github.com/pingcap/log"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/parser/terror"
	tidbutil "github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/logcrypt"
	"github.com/pingcap/tidb/pkg/util/logintegrity"
	"github.com/pingcap/tidb/pkg/util/logutil"
	smcrypto "github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"gopkg.in/natefinch/lumberjack.v2"
)

// Log formats
const (
	LogFormatText = "TEXT"
	LogFormatJSON = "JSON"
)

// Values of system variables
const (
	MaxAuditLogFileMaxSize                    uint64 = 100 * 1024        // 100GB
	MaxAuditLogFileMaxLifetime                uint64 = 30 * 24 * 60 * 60 // 30 days
	MaxAuditLogFileReservedBackups            uint64 = 1024
	MaxAuditLogFileReservedDays               uint64 = 1024
	MaxAuditLogIntegrityCheckpointIntervalSec uint64 = 24 * 60 * 60 // 1 day

	DefAuditLogName                      = "tidb-audit.log"
	DefAuditLogFormat                    = LogFormatText
	DefAuditLogFileMaxSize         int64 = 100              // 100MB
	DefAuditLogFileMaxLifetime     int64 = 1 * 24 * 60 * 60 // 1 day
	DefAuditLogFileReservedBackups int   = 10
	DefAuditLogFileReservedDays    int   = 0
	DefAuditLogRedact              bool  = true
	// DefAuditLogIntegrityCheckpointIntervalSec is the default interval, in
	// seconds, between audit log integrity checkpoints. Zero disables the
	// timer and leaves sealing to rotation and shutdown.
	DefAuditLogIntegrityCheckpointIntervalSec int64 = 60
)

type zapLoggerConfig struct {
	Filepath            string
	FileMaxSize         int64
	FileMaxLifetime     int64
	FileReservedBackups int
	FileReservedDays    int
	LogFormat           string
}

func (cfg zapLoggerConfig) zapCfgChanged(cmp LoggerConfig) bool {
	return cfg != cmp.zapLoggerConfig
}

// integrityActive reports whether audit log integrity sealing is in effect.
// Every file is sealed from its first byte as soon as SM crypto is configured,
// whether or not audit logging is enabled: the audit administration events
// that are logged while it is disabled are records too, and a file written
// without seals could never be told from a forged one afterwards.
func integrityActive() bool {
	return config.GetGlobalConfig().Security.SMCrypto.IsEnabled()
}

// LogEncrypted reports whether audit log files are written encrypted. The setting
// lives in the config file and only the crypto card backend supports it, so the
// value read at startup decides the format of every file.
func LogEncrypted() bool {
	return config.GetGlobalConfig().Security.SMCrypto.IsAuditLogEncrypted()
}

// LoggerConfig is the config for logger
type LoggerConfig struct {
	zapLoggerConfig
	Enabled    bool
	ConfigPath string
	Redact     bool
	Filter     *LogFilterRuleBundle
	// IntegrityCheckpointIntervalSec is the interval, in seconds, between
	// integrity checkpoints of the active audit log file. Zero disables the
	// timer and leaves sealing to rotation and shutdown.
	IntegrityCheckpointIntervalSec int64
}

// Logger is used to log audit logs
type Logger struct {
	writers *logWriters
	cfg     LoggerConfig

	ctx    context.Context
	cancel context.CancelFunc
}

// LoggerWithConfig creates a new Logger, reusing its writers when possible.
func LoggerWithConfig(ctx context.Context, cfg LoggerConfig, old *Logger) (*Logger, error) {
	if old != nil && old.cfg == cfg {
		return old, nil
	}
	var w *logWriters
	if old != nil {
		w = old.writers
	}
	if w == nil || old.cfg.zapCfgChanged(cfg) {
		if w != nil {
			// The old writers are closed before the new ones are built, so
			// that the bytes they still hold are flushed and the file they
			// wrote gets its final seal.
			if err := w.Close(); err != nil {
				logutil.BgLogger().Error("Fail to close audit log writer", zap.Error(err))
			}
		}
		var err error
		w, err = newZapLogger(cfg)
		if err != nil {
			return nil, err
		}
	}
	subCtx, cancel := context.WithCancel(ctx)
	return &Logger{writers: w, cfg: cfg, ctx: subCtx, cancel: cancel}, nil
}

// Rotate rotates the log.
func (l *Logger) Rotate() error {
	if l == nil || l.writers == nil {
		return errors.New("audit logger is not initialized")
	}
	return l.writers.Rotate()
}

// Checkpoint seals the bytes already written to the active file.
func (l *Logger) Checkpoint() error {
	if l == nil || l.writers == nil {
		return errors.New("audit logger is not initialized")
	}
	return l.writers.Checkpoint()
}

// Close flushes the final encrypted block, seals the file and closes the writers.
func (l *Logger) Close() error {
	if l == nil || l.writers == nil {
		return nil
	}
	if l.cancel != nil {
		l.cancel()
	}
	return l.writers.Close()
}

// Event logs the event
func (l *Logger) Event(fields []zap.Field) {
	if l == nil || l.writers == nil {
		terror.Log(errors.New("audit logger is not initialized"))
		return
	}
	l.writers.zapLogger.Info("", fields...)
}

func (l *Logger) loopCheckpoint(interval time.Duration) {
	go func() {
		defer tidbutil.Recover("audit", "loopCheckpoint", nil, false)
		// Seal at once: a writer that has just started may still owe a seal to
		// files a previous writer left behind, when the signer was not ready
		// at startup.
		if err := l.Checkpoint(); err != nil {
			logutil.BgLogger().Error("Fail to checkpoint audit log integrity", zap.Error(err))
		}
		ticker := time.NewTicker(interval)
		for {
			select {
			case <-ticker.C:
				if err := l.Checkpoint(); err != nil {
					logutil.BgLogger().Error("Fail to checkpoint audit log integrity", zap.Error(err))
				}
			case <-l.ctx.Done():
				ticker.Stop()
				return
			}
		}
	}()
}

func (l *Logger) loopCheckLogMaxLifetime(interval time.Duration) {
	go func() {
		defer tidbutil.Recover("audit", "loopCheckLogMaxLifetime", nil, false)
		ticker := time.NewTicker(interval)
		for {
			select {
			case <-ticker.C:
				if err := l.Rotate(); err != nil {
					logutil.BgLogger().Error("Fail to rotate audit log by tidb_audit_log_max_lifetime", zap.Error(err))
				}
			case <-l.ctx.Done():
				ticker.Stop()
				return
			}
		}
	}()
}

func getServerEndpoint() string {
	globalConf := config.GetGlobalConfig()
	var serverEndpoint strings.Builder
	for _, c := range fmt.Sprintf("%s-%d", globalConf.AdvertiseAddress, globalConf.Port) {
		if unicode.IsSpace(c) {
			serverEndpoint.WriteRune('_')
			continue
		}

		if c == '.' {
			serverEndpoint.WriteRune('-')
			continue
		}

		serverEndpoint.WriteRune(c)
	}
	return serverEndpoint.String()
}

func getFilePath(configPath string, format string) (string, error) {
	if configPath == "" {
		configPath = DefAuditLogName
	}
	if !filepath.IsAbs(configPath) {
		baseFolder := ""
		if logFile := config.GetGlobalConfig().Log.File.Filename; logFile != "" {
			baseFolder = filepath.Dir(logFile)
		} else {
			baseFolder = filepath.Dir(configPath)
		}
		if !filepath.IsAbs(baseFolder) {
			wd, err := os.Getwd()
			if err != nil {
				return "", err
			}
			baseFolder = filepath.Join(wd, baseFolder)
		}
		configPath = filepath.Join(baseFolder, configPath)
	}

	if format == LogFormatJSON {
		configPath = configPath + ".json"
	}

	return strings.ReplaceAll(configPath, "%e", getServerEndpoint()), nil
}

// newAuditLogWriter builds the rotated file writer. Compression changes the
// sealed bytes and is therefore disabled, including for encrypted logs.
func newAuditLogWriter(filename string, maxSize, maxBackups, maxAge int) *lumberjack.Logger {
	return &lumberjack.Logger{
		Filename:   filename,
		MaxSize:    maxSize,
		MaxBackups: maxBackups,
		MaxAge:     maxAge,
		LocalTime:  true,
	}
}

// logWriters serializes writes, checkpoints, rotation and shutdown. Size
// rotation happens before encryption so a CBC stream never spans files.
type logWriters struct {
	mu         sync.Mutex
	zapLogger  *zap.Logger
	output     zapcore.WriteSyncer
	rotate     func() error
	checkpoint func(logintegrity.Reason) error
	close      func() error
	encrypting *logcrypt.Writer
	size       int64 // Input bytes in the current file, including a buffered tail.
	maxSize    int64
	rotating   bool
	closed     bool
}

func (w *logWriters) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return 0, os.ErrClosed
	}
	if w.rotating || w.maxSize > 0 && w.size > 0 && w.size+int64(len(p)) > w.maxSize {
		if err := w.rotateLocked(); err != nil {
			return 0, err
		}
	}
	n, err := w.output.Write(p)
	w.size += int64(n)
	return n, err
}

func (w *logWriters) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.output.Sync()
}

func (w *logWriters) Checkpoint() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return os.ErrClosed
	}
	if w.checkpoint == nil {
		return nil
	}
	return w.checkpoint(logintegrity.ReasonTimer)
}

func (w *logWriters) Rotate() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return os.ErrClosed
	}
	return w.rotateLocked()
}

func (w *logWriters) rotateLocked() error {
	// If rotation fails after padding the tail, retry it before accepting more
	// input: padding must never appear in the middle of a file.
	w.rotating = true
	if err := w.flushLocked(); err != nil {
		return err
	}
	return w.rotate()
}

func (w *logWriters) flushLocked() error {
	if w.encrypting != nil {
		_, err := w.encrypting.Flush()
		return err
	}
	return nil
}

func (w *logWriters) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	if err := w.flushLocked(); err != nil {
		return err
	}
	w.closed = true
	return w.close()
}

func newZapLogger(cfg LoggerConfig) (*logWriters, error) {
	return newZapLoggerWith(cfg, func(data []byte) ([]byte, uint32, error) {
		return smcrypto.HMACSM3Managed(context.Background(), data)
	}, logcrypt.NewWriter)
}

func newZapLoggerWith(cfg LoggerConfig, signer logintegrity.Signer, newEncrypting func(io.Writer) (*logcrypt.Writer, error)) (_ *logWriters, err error) {
	if st, err := os.Stat(cfg.Filepath); err == nil {
		if st.IsDir() {
			return nil, errors.New("can't use directory as log file name")
		}
	}

	zapCfg := &log.Config{
		Level:         "info",
		DisableCaller: true,
		File: log.FileLogConfig{
			Filename:   cfg.Filepath,
			MaxSize:    int(cfg.FileMaxSize),
			MaxBackups: cfg.FileReservedBackups,
			MaxDays:    cfg.FileReservedDays,
		},
	}

	integrityEnabled := integrityActive()
	encrypted := LogEncrypted()
	maxSize := zapCfg.File.MaxSize
	w := &logWriters{}
	if encrypted || integrityEnabled {
		maxSize = maxLumberjackSizeMB
		w.maxSize = cfg.FileMaxSize * 1024 * 1024
	}
	writer := newAuditLogWriter(cfg.Filepath, maxSize, cfg.FileReservedBackups, cfg.FileReservedDays)
	w.output = zapcore.AddSync(writer)
	w.close = writer.Close
	defer func() {
		if err != nil {
			_ = w.close()
		}
	}()
	w.rotate = func() error {
		if err := writer.Rotate(); err != nil {
			return err
		}
		w.size = 0
		w.rotating = false
		if w.encrypting != nil {
			_, err := w.encrypting.Rotate()
			return err
		}
		return nil
	}
	if integrityEnabled {
		// A non-empty active file is rotated aside before the first seal and
		// its bytes are sealed as found, so that a file is never written by
		// two writers.
		sealing, err := logintegrity.NewWriter(logintegrity.Config{
			LogPath:      cfg.Filepath,
			ManifestPath: integrityManifestPath(cfg.Filepath),
			Output:       writer,
			Sync:         func() error { return syncFile(cfg.Filepath) },
			Rotate:       w.rotate,
			Signer:       signer,
			Now:          time.Now,
			OnError: func(err error) {
				logutil.BgLogger().Error("Fail to seal audit log integrity", zap.Error(err))
			},
			OnAdopt: func(file string, unsealed int64) {
				logutil.BgLogger().Warn("Audit log bytes that no seal covered were sealed as found",
					zap.String("file", file), zap.Int64("unsealed_bytes", unsealed))
			},
		})
		if err != nil {
			return nil, err
		}
		w.output = sealing
		w.rotate = sealing.Rotate
		w.checkpoint = sealing.Checkpoint
		w.close = sealing.Close
	}
	if encrypted {
		// Seal the header and ciphertext actually written to the file.
		w.encrypting, err = newEncrypting(w.output)
		if err != nil {
			return nil, err
		}
		w.output = w.encrypting
	}

	logger, props, err := log.InitLoggerWithWriteSyncer(
		zapCfg,
		w,
		zapcore.AddSync(&errLogWriter{}),
	)

	if err != nil {
		return nil, err
	}

	var newEncoder zapcore.Encoder
	if cfg.LogFormat == LogFormatJSON {
		newEncoder = zapcore.NewJSONEncoder(zapcore.EncoderConfig{
			TimeKey:    LogKeyTime,
			EncodeTime: log.DefaultTimeEncoder,
		})
	}

	if newEncoder != nil {
		newCore := log.NewTextCore(newEncoder, props.Syncer, props.Level)
		logger = logger.WithOptions(zap.WrapCore(func(core zapcore.Core) zapcore.Core {
			return newCore
		}))
	}

	w.zapLogger = logger
	return w, nil
}

// Protected logs rotate in logWriters before encryption and sealing. Keep
// lumberjack's automatic rotation above the supported 100 GiB log limit.
const maxLumberjackSizeMB = 1 << 20

func integrityManifestPath(logPath string) string {
	return filepath.Join(filepath.Dir(logPath), "log-integrity", filepath.Base(logPath)+".manifest")
}

func syncFile(path string) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
