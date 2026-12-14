package config

import (
	"fmt"
	"reflect"
	"sync"

	"github.com/spf13/viper"
)

// declaredDefaults is the configuration setDefaults alone gives.
func declaredDefaults() (Config, error) {
	v := viper.New()
	setDefaults(v)
	var declared Config
	if err := v.Unmarshal(&declared); err != nil {
		return Config{}, fmt.Errorf("declared defaults: %w", err)
	}
	return declared, nil
}

// declared is declaredDefaults, computed once. setDefaults holds constants,
// so it can only fail on a programming error, which every test of this
// package reports.
var declared = sync.OnceValue(func() Config {
	d, err := declaredDefaults()
	if err != nil {
		panic(err)
	}
	return d
})

// WithDefaults returns d with each zero duration or count at its declared
// default. A loaded configuration has none: validation refuses a 0. The discoverer applies it to the section
// it receives, so a section built by hand (its tests build about 140) gets
// the values LoadConfig would give, from this one owner of the defaults.
func (d DiscoveryConfig) WithDefaults() DiscoveryConfig {
	return withDefaults(d, declared().Discovery)
}

// WithDefaults returns c with each zero duration or count at its declared
// default; see DiscoveryConfig.WithDefaults. The log shipper applies it.
func (c LogsConfig) WithDefaults() LogsConfig {
	return withDefaults(c, declared().Logs)
}

// withDefaults sets each zero non-boolean field of section to the field of
// defaults. A boolean's false is a setting, never "unset".
func withDefaults[T any](section, defaults T) T {
	v, dv := reflect.ValueOf(&section).Elem(), reflect.ValueOf(defaults)
	for i := range v.NumField() {
		if f := v.Field(i); f.Kind() != reflect.Bool && f.IsZero() {
			f.Set(dv.Field(i))
		}
	}
	return section
}
