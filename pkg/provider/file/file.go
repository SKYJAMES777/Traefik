package file

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/traefik/traefik/v2/pkg/config/dynamic"
	"github.com/traefik/traefik/v2/pkg/log"
	"github.com/traefik/traefik/v2/pkg/safe"
)

const (
	// debounceDelay is the time to wait after the last event before triggering a reload.
	debounceDelay = 100 * time.Millisecond
	// maxRetries is the maximum number of retries for reading a file after a partial write.
	maxRetries = 3
	// retryDelay is the delay between retries.
	retryDelay = 50 * time.Millisecond
)

// Provider holds configuration for the file provider.
type Provider struct {
	Watch     bool          `description:"Watch provider" json:"watch,omitempty" toml:"watch,omitempty" yaml:"watch,omitempty" export:"true"`
	Filename  string        `description:"Override default configuration template. Only works for file provider." json:"filename,omitempty" toml:"filename,omitempty" yaml:"filename,omitempty"`
	Directory string        `description:"Load dynamic configuration from one or more .toml or .yaml files in a directory." json:"directory,omitempty" toml:"directory,omitempty" yaml:"directory,omitempty"`
	DebugLogGeneratedTemplate bool `description:"Enable debug logging of generated configuration template." json:"debugLogGeneratedTemplate,omitempty" toml:"debugLogGeneratedTemplate,omitempty" yaml:"debugLogGeneratedTemplate,omitempty" export:"true"`

	watcher     *fsnotify.Watcher
	cancel      context.CancelFunc
	mu          sync.Mutex
	debounceTimer *time.Timer
}

// Init the provider.
func (p *Provider) Init() error {
	return nil
}

// Provide creates the configuration watcher.
func (p *Provider) Provide(cfgChan chan<- dynamic.Message, pool *safe.Pool) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.Watch {
		watcher, err := fsnotify.NewWatcher()
		if err != nil {
			return fmt.Errorf("file provider: failed to create watcher: %w", err)
		}
		p.watcher = watcher

		ctx, cancel := context.WithCancel(context.Background())
		p.cancel = cancel

		pool.GoCtx(func(ctx context.Context) {
			p.watch(ctx, cfgChan)
		})
	}

	// Initial load
	if err := p.loadFileConfig(cfgChan); err != nil {
		return fmt.Errorf("file provider: initial load failed: %w", err)
	}

	return nil
}

// Stop stops the provider.
func (p *Provider) Stop() {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.cancel != nil {
		p.cancel()
	}
	if p.watcher != nil {
		p.watcher.Close()
	}
	if p.debounceTimer != nil {
		p.debounceTimer.Stop()
	}
}

func (p *Provider) watch(ctx context.Context, cfgChan chan<- dynamic.Message) {
	logger := log.FromContext(ctx)

	// Add directories/files to watch
	if p.Directory != "" {
		if err := p.watchDirectory(ctx); err != nil {
			logger.Errorf("Failed to watch directory: %v", err)
			return
		}
	} else if p.Filename != "" {
		if err := p.watcher.Add(p.Filename); err != nil {
			logger.Errorf("Failed to watch file: %v", err)
			return
		}
	}

	// Event debouncing
	var debounceC <-chan time.Time
	p.mu.Lock()
	p.debounceTimer = time.NewTimer(0)
	if !p.debounceTimer.Stop() {
		<-p.debounceTimer.C
	}
	p.mu.Unlock()

	for {
		select {
		case <-ctx.Done():
			return
		case event, ok := <-p.watcher.Events:
			if !ok {
				logger.Error("File watcher event channel closed unexpectedly")
				return
			}

			// Handle atomic writes: IN_CREATE followed by RENAME
			if event.Op&fsnotify.Create == fsnotify.Create || event.Op&fsnotify.Write == fsnotify.Write || event.Op&fsnotify.Rename == fsnotify.Rename {
				logger.Debugf("File event: %s", event)

				// Reset debounce timer
				p.mu.Lock()
				p.debounceTimer.Reset(debounceDelay)
				debounceC = p.debounceTimer.C
				p.mu.Unlock()
			}

		case err, ok := <-p.watcher.Errors:
			if !ok {
				logger.Error("File watcher error channel closed unexpectedly")
				return
			}
			logger.Errorf("File watcher error: %v", err)

		case <-debounceC:
			// Debounce period elapsed, trigger reload
			logger.Debug("Debounce timer fired, triggering reload")
			if err := p.loadFileConfig(cfgChan); err != nil {
				logger.Errorf("Failed to load file config after debounce: %v", err)
			}
			// Reset debounce channel to avoid immediate re-trigger
			p.mu.Lock()
			p.debounceTimer.Stop()
			debounceC = nil
			p.mu.Unlock()
		}
	}
}

func (p *Provider) watchDirectory(ctx context.Context) error {
	logger := log.FromContext(ctx)

	// Walk the directory and add all files and subdirectories
	return filepath.Walk(p.Directory, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			logger.Errorf("Error walking directory %s: %v", path, err)
			return nil // continue walking
		}

		// Add the path to the watcher
		if err := p.watcher.Add(path); err != nil {
			logger.Errorf("Failed to add %s to watcher: %v", path, err)
			return nil // continue walking
		}

		return nil
	})
}

func (p *Provider) loadFileConfig(cfgChan chan<- dynamic.Message) error {
	logger := log.WithoutContext()

	var configuration *dynamic.Configuration
	var err error

	if p.Directory != "" {
		configuration, err = p.loadDirectoryConfig()
	} else if p.Filename != "" {
		configuration, err = p.loadFileConfigWithRetry()
	} else {
		return fmt.Errorf("file provider: no filename or directory specified")
	}

	if err != nil {
		return fmt.Errorf("file provider: failed to load configuration: %w", err)
	}

	if configuration == nil {
		logger.Debug("No configuration loaded from file provider")
		return nil
	}

	logger.Debug("Configuration loaded from file provider")
	cfgChan <- dynamic.Message{
		ProviderName:  "file",
		Configuration: configuration,
	}

	return nil
}

func (p *Provider) loadFileConfigWithRetry() (*dynamic.Configuration, error) {
	var lastErr error
	for i := 0; i < maxRetries; i++ {
		config, err := p.loadFileConfigOnce()
		if err == nil {
			return config, nil
		}
		lastErr = err
		log.WithoutContext().Debugf("Retrying file load after error: %v (attempt %d/%d)", err, i+1, maxRetries)
		time.Sleep(retryDelay)
	}
	return nil, fmt.Errorf("failed to load file after %d retries: %w", maxRetries, lastErr)
}

func (p *Provider) loadFileConfigOnce() (*dynamic.Configuration, error) {
	// Read the file content
	data, err := os.ReadFile(p.Filename)
	if err != nil {
		return nil, fmt.Errorf("failed to read file %s: %w", p.Filename, err)
	}

	// Parse based on extension
	ext := filepath.Ext(p.Filename)
	switch ext {
	case ".toml":
		return p.decodeTomlConfig(data)
	case ".yaml", ".yml":
		return p.decodeYamlConfig(data)
	default:
		return nil, fmt.Errorf("unsupported file extension: %s", ext)
	}
}

func (p *Provider) loadDirectoryConfig() (*dynamic.Configuration, error) {
	// Implementation for loading directory configuration
	// This is a placeholder; actual implementation would aggregate files
	return nil, nil
}

func (p *Provider) decodeTomlConfig(data []byte) (*dynamic.Configuration, error) {
	// Placeholder for TOML decoding
	return nil, nil
}

func (p *Provider) decodeYamlConfig(data []byte) (*dynamic.Configuration, error) {
	// Placeholder for YAML decoding
	return nil, nil
}
