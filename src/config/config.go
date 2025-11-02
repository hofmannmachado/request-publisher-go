package config

import (
	"fmt"
	"os"
	"runtime"
	"strings"
	"time"

	"github.com/spf13/viper"
)

type App struct {
	Name              string        `yaml:"name"`
	Version           string        `yaml:"version"`
	Env               string        `yaml:"env"`
	PollInterval      time.Duration `yaml:"poll_interval" mapstructure:"poll_interval"`
	MaxConcurrentJobs int           `yaml:"max_concurrent_jobs" mapstructure:"max_concurrent_jobs"`
}

type DBOptions struct {
	MaxOpenConns    int           `mapstructure:"max_open_conns"`
	MaxIdleConns    int           `mapstructure:"max_idle_conns"`
	ConnMaxLifetime time.Duration `mapstructure:"conn_max_lifetime"`
	PingTimeout     time.Duration `mapstructure:"ping_timeout"`
}

type DB struct {
	Driver   string    `yaml:"driver"`
	Host     string    `yaml:"host"`
	Port     int       `yaml:"port"`
	Service  string    `yaml:"service"`
	Username string    `yaml:"username"`
	Password string    `yaml:"password"`
	Options  DBOptions `yaml:"options"`
}

type MQ struct {
	Host       string `yaml:"host"              mapstructure:"host"`
	Port       int    `yaml:"port"              mapstructure:"port"`
	Username   string `yaml:"username"          mapstructure:"username"`
	Password   string `yaml:"password"          mapstructure:"password"`
	Vhost      string `yaml:"vhost"             mapstructure:"vhost"`
	Exchange   string `yaml:"exchange"          mapstructure:"exchange"`
	RoutingKey string `yaml:"routing_key"       mapstructure:"routing_key"`
}

type Log struct {
	Level       string `yaml:"level"`
	JSON        bool   `yaml:"json"`
	AppFile     string `mapstructure:"app_file"`
	PayloadFile string `mapstructure:"payload_file"`
	MaxSizeMB   int    `mapstructure:"max_size_mb"`
	MaxBackups  int    `mapstructure:"max_backups"`
	MaxAgeDays  int    `mapstructure:"max_age_days"`
}

type AppConfig struct {
	App App `yaml:"app"`
	DB  DB  `yaml:"db"`
	MQ  MQ  `yaml:"mq"`
	Log Log `yaml:"log"`
}

// --------------------
// Loader
// --------------------
func Load(path string, configName string) (*AppConfig, error) {
	viper.SetConfigName(configName)
	viper.SetConfigType("yaml")
	viper.AddConfigPath(path)

	viper.AutomaticEnv()
	viper.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))

	if err := viper.ReadInConfig(); err != nil {
		return nil, fmt.Errorf("fatal error config file: %w", err)
	}

	var cfg AppConfig
	if err := viper.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("unmarshal config: %w", err)
	}

	printBanner(&cfg)

	return &cfg, nil
}

// --------------------
// Banner
// --------------------

func printBanner(cfg *AppConfig) {
	banner, err := os.ReadFile("../resources/banner.txt")
	if err != nil {
		fmt.Println("banner not found:", err)
		return
	}

	fmt.Println(string(banner))
	fmt.Println("==========================================================================================================")
	fmt.Println("Go version:          ", runtime.Version())
	fmt.Println("App version:         ", cfg.App.Version, "-", cfg.App.Env)
	fmt.Println("App name:            ", cfg.App.Name)
	fmt.Printf("Log Level:            %s \n", cfg.Log.Level)
	fmt.Printf("                      JSON Format:[%t] AppFile:[%s] PayloadFile:[%s]\n", cfg.Log.JSON, cfg.Log.AppFile, cfg.Log.PayloadFile)

	fmt.Printf("                      size:[%dMB] backups:[%d] age:[%ddays]\n",
		cfg.Log.MaxSizeMB,
		cfg.Log.MaxBackups,
		cfg.Log.MaxAgeDays,
	)
	fmt.Printf("DB:                   %s@%s:%d/%s [%s] \n",
		cfg.DB.Username,
		cfg.DB.Host,
		cfg.DB.Port,
		cfg.DB.Service,
		cfg.DB.Driver,
	)
	fmt.Printf("                      maxOpen:[%d] maxIdle:[%d] maxLifetime:[%s] pingTimeout:[%s]\n",
		cfg.DB.Options.MaxOpenConns,
		cfg.DB.Options.MaxIdleConns,
		cfg.DB.Options.ConnMaxLifetime,
		cfg.DB.Options.PingTimeout,
	)
	fmt.Printf("Queue:                %s@%s:%d%s\n",
		cfg.MQ.Username,
		cfg.MQ.Host,
		cfg.MQ.Port,
		cfg.MQ.Vhost,
	)
	fmt.Printf("                      exchange:[%s] routingKey:[%s]\n",
		cfg.MQ.Exchange,
		cfg.MQ.RoutingKey,
	)
	fmt.Println("Poll interval      : ", cfg.App.PollInterval)
	fmt.Println("Concurrent Jobs    : ", cfg.App.MaxConcurrentJobs)
	fmt.Println("==========================================================================================================")

}
