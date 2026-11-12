package audit

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode"

	"github.com/pingcap/errors"
	"github.com/pingcap/log"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/parser/terror"
	tidbutil "github.com/pingcap/tidb/pkg/util"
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
// Enabling audit logging after the logger was created must rebuild the writer:
// the sealing writer is only installed when this is true, and reusing the
// previous plain writer would silently make checkpoints no-ops.
func integrityActive(cfg LoggerConfig) bool {
	return cfg.Enabled && config.GetGlobalConfig().Security.SMCrypto.IsEnabled()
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
	zapLogger  *zap.Logger
	rotate     func() error
	checkpoint func(logintegrity.Reason) error
	cfg        LoggerConfig

	ctx    context.Context
	cancel context.CancelFunc
}

// LoggerWithConfig creates a new Logger, it will reuse some inner states if possible
func LoggerWithConfig(ctx context.Context, cfg LoggerConfig, old *Logger) (_ *Logger, err error) {
	if old != nil && old.cfg == cfg {
		return old, nil
	}

	var zapLogger *zap.Logger
	var rotate func() error
	var checkpoint func(logintegrity.Reason) error

	if old == nil || old.cfg.zapCfgChanged(cfg) || integrityActive(old.cfg) != integrityActive(cfg) {
		if zapLogger, rotate, checkpoint, err = newZapLogger(cfg); err != nil {
			return nil, err
		}
	} else {
		zapLogger = old.zapLogger
		rotate = old.rotate
		checkpoint = old.checkpoint
	}

	subCtx, cancel := context.WithCancel(ctx)
	return &Logger{
		zapLogger:  zapLogger,
		rotate:     rotate,
		checkpoint: checkpoint,
		cfg:        cfg,
		ctx:        subCtx,
		cancel:     cancel,
	}, nil
}

// Rotate rotates the log
func (l *Logger) Rotate() error {
	if l == nil {
		return errors.New("audit logger is not initialized")
	}
	return l.rotate()
}

// Checkpoint seals the bytes written to the active audit log file so far.
func (l *Logger) Checkpoint() error {
	return l.checkpointWithReason(logintegrity.ReasonTimer)
}

func (l *Logger) checkpointWithReason(reason logintegrity.Reason) error {
	if l == nil {
		return errors.New("audit logger is not initialized")
	}
	if l.checkpoint == nil {
		return nil
	}
	return l.checkpoint(reason)
}

// Event logs the event
func (l *Logger) Event(fields []zap.Field) {
	if l == nil {
		terror.Log(errors.New("audit logger is not initialized"))
		return
	}
	l.zapLogger.Info("", fields...)
}

func (l *Logger) loopCheckpoint(interval time.Duration) {
	go func() {
		defer tidbutil.Recover("audit", "loopCheckpoint", nil, false)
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

// newAuditLogWriter builds the rotated audit log writer. Compression must stay
// disabled: integrity seals are computed over the plain bytes the process
// writes, and the verifier does not decompress .gz files. If compression is
// ever enabled, logintegrity has to be extended first; see
// TestAuditLogCompressionDisabled.
func newAuditLogWriter(filename string, maxSize, maxBackups, maxAge int) *lumberjack.Logger {
	return &lumberjack.Logger{
		Filename:   filename,
		MaxSize:    maxSize,
		MaxBackups: maxBackups,
		MaxAge:     maxAge,
		LocalTime:  true,
	}
}

func newZapLogger(cfg LoggerConfig) (*zap.Logger, func() error, func(logintegrity.Reason) error, error) {
	if st, err := os.Stat(cfg.Filepath); err == nil {
		if st.IsDir() {
			return nil, nil, nil, errors.New("can't use directory as log file name")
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

	integrityEnabled := integrityActive(cfg)
	maxSize := zapCfg.File.MaxSize
	if integrityEnabled {
		// Integrity rotation is driven by the sealing writer so a file is
		// always sealed before it is rotated. Keep lumberjack's own size
		// rotation out of the way; it still handles backup retention.
		maxSize = maxLumberjackSizeMB
	}
	// use lumberjack to logrotate
	writer := newAuditLogWriter(zapCfg.File.Filename, maxSize, zapCfg.File.MaxBackups, zapCfg.File.MaxDays)

	output := zapcore.AddSync(writer)
	rotate := writer.Rotate
	var checkpoint func(logintegrity.Reason) error
	if integrityEnabled {
		// The online digest only covers bytes written through this sealing
		// writer. Any content that already exists cannot be vouched for, so
		// rotate a non-empty log into its own file before starting a new
		// stream. This also applies when a configuration change recreates the
		// logger on the same path; skipping it there would produce a seal whose
		// digest covers only the bytes written after the reload.
		if st, err := os.Stat(cfg.Filepath); err == nil && st.Size() > 0 {
			if err := writer.Rotate(); err != nil {
				return nil, nil, nil, err
			}
		}
		sealingWriter, err := logintegrity.NewWriter(logintegrity.Config{
			LogPath:      cfg.Filepath,
			ManifestPath: integrityManifestPath(cfg.Filepath),
			Output:       writer,
			Sync: func() error {
				return syncFile(cfg.Filepath)
			},
			Rotate: writer.Rotate,
			Signer: func(data []byte) ([]byte, uint32, error) {
				return smcrypto.HMACSM3Managed(context.Background(), data)
			},
			MaxFileSize: cfg.FileMaxSize * 1024 * 1024,
			Now:         time.Now,
			OnError: func(err error) {
				logutil.BgLogger().Error("Fail to seal audit log integrity", zap.Error(err))
			},
		})
		if err != nil {
			return nil, nil, nil, err
		}
		output = sealingWriter
		rotate = sealingWriter.Rotate
		checkpoint = sealingWriter.Checkpoint
	}

	logger, props, err := log.InitLoggerWithWriteSyncer(
		zapCfg,
		output,
		zapcore.AddSync(&errLogWriter{}),
	)

	if err != nil {
		return nil, nil, nil, err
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

	return logger, rotate, checkpoint, nil
}

// maxLumberjackSizeMB is deliberately larger than the maximum audit log size
// allowed by tidb_audit_log_file_max_size (100GB = 102400MB). Lumberjack never
// rotates on its own; the sealing writer is the only size-based rotation
// trigger, so every file is sealed before it is rotated. Keep this value
// within lumberjack's int range.
const maxLumberjackSizeMB = 1 << 20 // 1 TiB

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
