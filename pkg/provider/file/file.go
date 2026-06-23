package file

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
	"github.com/traefik/traefik/v3/pkg/log"
	"github.com/traefik/traefik/v3/pkg/safe"
)

const (
	debounceDuration = 100 * time.Millisecond
	maxRetries       = 3
	retryDelay       = 50 * time.Millisecond
)

// Provider holds configuration for the file provider.
type Provider struct {
	Watch    bool          `description:"Watch provider" json:"watch,omitempty" toml:"watch,omitempty" yaml:"watch,omitempty" export:"true"`
	Filename string        `description:"Override default configuration template. Only works in a limited number of use cases." json:"filename,omitempty" toml:"filename,omitempty" yaml:"filename,omitempty"`
	DebugLogGeneratedTemplate bool `description:"Enable debug logging of generated configuration template." json:"debugLogGeneratedTemplate,omitempty" toml:"debugLogGeneratedTemplate,omitempty" yaml:"debugLogGeneratedTemplate,omitempty" export:"true"`

	fileWatcher  *fsnotify.Watcher
	watchedFiles map[string]struct{}
	mu           sync.Mutex
	debounceTimer *time.Timer
	stopCh       chan struct{}
}

// Init the provider.
func (p *Provider) Init() error {
	if p.Filename == "" {
		return fmt.Errorf("filename is required")
	}
	return nil
}

// Provide provides the configuration to traefik via the given channel.
func (p *Provider) Provide(cfgChan chan<- dynamic.Message, pool *safe.Pool) error {
	p.stopCh = make(chan struct{})

	if p.Watch {
		var err error
		p.fileWatcher, err = fsnotify.NewWatcher()
		if err != nil {
			return fmt.Errorf("failed to create file watcher: %w", err)
		}

		p.watchedFiles = make(map[string]struct{})

		// Watch the directory containing the file to handle atomic writes (rename/replace)
		dir := filepath.Dir(p.Filename)
		if err := p.fileWatcher.Add(dir); err != nil {
			return fmt.Errorf("failed to watch directory %s: %w", dir, err)
		}

		// Also watch the file itself if it exists
		if _, err := os.Stat(p.Filename); err == nil {
			if err := p.fileWatcher.Add(p.Filename); err != nil {
				return fmt.Errorf("failed to watch file %s: %w", p.Filename, err)
			}
			p.watchedFiles[p.Filename] = struct{}{}
		}

		pool.GoCtx(func(ctx context.Context) {
			p.watchLoop(ctx, cfgChan)
		})
	}

	// Initial load
	p.loadFileConfig(cfgChan)
	return nil
}

func (p *Provider) watchLoop(ctx context.Context, cfgChan chan<- dynamic.Message) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-p.stopCh:
			return
		case event, ok := <-p.fileWatcher.Events:
			if !ok {
				return
			}
			p.handleEvent(ctx, cfgChan, event)
		case err, ok := <-p.fileWatcher.Errors:
			if !ok {
				return
			}
			log.FromContext(ctx).Errorf("File watcher error: %v", err)
		}
	}
}

func (p *Provider) handleEvent(ctx context.Context, cfgChan chan<- dynamic.Message, event fsnotify.Event) {
	p.mu.Lock()
	defer p.mu.Unlock()

	// Handle atomic writes: if the event is on the directory (CREATE, RENAME) for the target file
	if event.Name == filepath.Dir(p.Filename) || filepath.Dir(event.Name) == filepath.Dir(p.Filename) {
		// Check if the target file was created or renamed
		if event.Op&(fsnotify.Create|fsnotify.Rename) != 0 {
			// Re-add the file to the watcher if it was replaced
			if _, err := os.Stat(p.Filename); err == nil {
				if _, watched := p.watchedFiles[p.Filename]; !watched {
					if err := p.fileWatcher.Add(p.Filename); err != nil {
						log.FromContext(ctx).Errorf("Failed to re-add file %s to watcher: %v", p.Filename, err)
						return
					}
					p.watchedFiles[p.Filename] = struct{}{}
				}
			}
		}
		// If the file was removed, remove from watched set
		if event.Op&fsnotify.Remove != 0 {
			delete(p.watchedFiles, event.Name)
		}
	}

	// Only trigger reload if the event is on the target file itself
	if event.Name != p.Filename {
		return
	}

	// Debounce rapid events
	if p.debounceTimer != nil {
		p.debounceTimer.Stop()
	}
	p.debounceTimer = time.AfterFunc(debounceDuration, func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.loadFileConfig(cfgChan)
	})
}

func (p *Provider) loadFileConfig(cfgChan chan<- dynamic.Message) {
	var lastErr error
	for i := 0; i < maxRetries; i++ {
		if i > 0 {
			time.Sleep(retryDelay)
		}
		content, err := os.ReadFile(p.Filename)
		if err != nil {
			lastErr = err
			continue
		}

		configuration, err := p.decodeConfiguration(string(content))
		if err != nil {
			lastErr = err
			continue
		}

		cfgChan <- dynamic.Message{
			ProviderName:  "file",
			Configuration: configuration,
		}
		return
	}

	log.WithoutContext().Errorf("Failed to load file configuration after %d retries: %v", maxRetries, lastErr)
}

func (p *Provider) decodeConfiguration(content string) (*dynamic.Configuration, error) {
	// Placeholder for actual decoding logic
	return &dynamic.Configuration{}, nil
}

// Stop stops the provider and cleans up resources.
func (p *Provider) Stop() {
	if p.stopCh != nil {
		close(p.stopCh)
	}
	if p.fileWatcher != nil {
		p.fileWatcher.Close()
	}
	if p.debounceTimer != nil {
		p.debounceTimer.Stop()
	}
}
