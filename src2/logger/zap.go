package logger

import (
	"os"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"gopkg.in/natefinch/lumberjack.v2"
)

type Config struct {
	Level       string
	JSON        bool
	AppFile     string
	PayloadFile string
	MaxSizeMB   int
	MaxBackups  int
	MaxAgeDays  int
}

type Loggers struct {
	App     *zap.Logger
	Payload *zap.Logger
}

func New(cfg Config) (*Loggers, error) {
	// 1. nível de log
	zapLevel, err := parseLevel(cfg.Level)
	if err != nil {
		return nil, err
	}

	// 2. encoders
	appEncoder := buildAppEncoder(cfg.JSON)
	fileEncoder := buildFileEncoder()
	payloadEncoder := buildPayloadEncoder() // campo principal: "payload"

	// 3. destinos
	stdoutWS := zapcore.Lock(os.Stdout)

	appFileWS := zapcore.AddSync(&lumberjack.Logger{
		Filename:   cfg.AppFile,
		MaxSize:    cfg.MaxSizeMB,
		MaxBackups: cfg.MaxBackups,
		MaxAge:     cfg.MaxAgeDays,
		Compress:   true,
	})

	payloadFileWS := zapcore.AddSync(&lumberjack.Logger{
		Filename:   cfg.PayloadFile,
		MaxSize:    cfg.MaxSizeMB,
		MaxBackups: cfg.MaxBackups,
		MaxAge:     cfg.MaxAgeDays,
		Compress:   true,
	})

	// 4. cores
	appCore := zapcore.NewTee(
		zapcore.NewCore(appEncoder, stdoutWS, zapLevel),
		zapcore.NewCore(fileEncoder, appFileWS, zapLevel),
	)

	payloadCore := zapcore.NewCore(payloadEncoder, payloadFileWS, zapLevel)

	// 5. loggers
	appLogger := zap.New(appCore,
		zap.AddCaller(),
		zap.AddCallerSkip(1),
	)

	// payloadLogger sem caller, sem nível
	payloadLogger := zap.New(payloadCore)

	return &Loggers{
		App:     appLogger,
		Payload: payloadLogger,
	}, nil
}

// ---------------------------
// Auxiliares
// ---------------------------

func parseLevel(lvl string) (zapcore.Level, error) {
	var zl zapcore.Level
	if err := zl.UnmarshalText([]byte(lvl)); err != nil {
		switch lvl {
		case "DEBUG", "Debug":
			zl = zapcore.DebugLevel
		case "INFO", "Info":
			zl = zapcore.InfoLevel
		case "WARN", "Warn", "WARNING", "Warning":
			zl = zapcore.WarnLevel
		case "ERROR", "Error":
			zl = zapcore.ErrorLevel
		default:
			return zapcore.InfoLevel, err
		}
	}
	return zl, nil
}

// Logger principal (stdout)
func buildAppEncoder(asJSON bool) zapcore.Encoder {
	encCfg := baseEncoderConfig()
	if asJSON {
		return zapcore.NewJSONEncoder(encCfg)
	}
	return zapcore.NewConsoleEncoder(encCfg)
}

// Arquivo app
func buildFileEncoder() zapcore.Encoder {
	encCfg := baseEncoderConfig()
	return zapcore.NewJSONEncoder(encCfg)
}

// Payload log — sem "level"/"caller", campo principal = "payload"
func buildPayloadEncoder() zapcore.Encoder {
	encCfg := zapcore.EncoderConfig{
		TimeKey:        "ts",
		LevelKey:       "",
		CallerKey:      "",
		NameKey:        "",
		MessageKey:     "payload", // 👈 principal campo
		StacktraceKey:  "",
		EncodeTime:     iso8601TimeEncoder,
		EncodeDuration: zapcore.StringDurationEncoder,
	}
	return zapcore.NewJSONEncoder(encCfg)
}

// Encoder base comum (para app log)
func baseEncoderConfig() zapcore.EncoderConfig {
	return zapcore.EncoderConfig{
		TimeKey:        "ts",
		LevelKey:       "level",
		NameKey:        "logger",
		CallerKey:      "caller",
		MessageKey:     "msg",
		StacktraceKey:  "stack",
		LineEnding:     zapcore.DefaultLineEnding,
		EncodeLevel:    zapcore.LowercaseLevelEncoder,
		EncodeTime:     iso8601TimeEncoder,
		EncodeDuration: zapcore.StringDurationEncoder,
		EncodeCaller:   zapcore.ShortCallerEncoder,
	}
}

func iso8601TimeEncoder(t time.Time, enc zapcore.PrimitiveArrayEncoder) {
	enc.AppendString(t.UTC().Format(time.RFC3339Nano))
}
