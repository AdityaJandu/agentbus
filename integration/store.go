package integration

// The integrations control keeps: integrations.json in its data folder,
// written whole by rename, as tools.json is. Each add and remove is recorded
// by the API (integration.added, integration.removed) before it answers.

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

// FileName is the file in the data folder that holds the integrations.
const FileName = "integrations.json"

// MaxIntegrations bounds how many are kept.
const MaxIntegrations = 50

// Errors.
var (
	ErrExists   = errors.New("integration: one of that name is kept already")
	ErrNotFound = errors.New("integration: no such integration")
	ErrFull     = errors.New("integration: too many integrations")
	ErrUnread   = errors.New("integration: " + FileName + " cannot be read")
	ErrUnsaved  = errors.New("integration: the integrations could not be saved")
)

// Store keeps the integrations. Nil Path keeps them in memory, for tests.
type Store struct {
	path string
	mu   sync.Mutex
	list []Record // by name
}

type file struct {
	Integrations []Record `json:"integrations"`
}

// Open reads the store at path; a missing file is none kept.
func Open(path string) (*Store, error) {
	s := &Store{path: path}
	if path == "" {
		return s, nil
	}
	b, err := os.ReadFile(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return s, nil
	case err != nil:
		return nil, ErrUnread
	}
	var f file
	if json.Unmarshal(b, &f) != nil {
		return nil, ErrUnread
	}
	s.list = f.Integrations
	sort.Slice(s.list, func(i, j int) bool { return s.list[i].Name < s.list[j].Name })
	return s, nil
}

// List is every integration, by name.
func (s *Store) List() []Record {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Record(nil), s.list...)
}

// Get is the integration named name.
func (s *Store) Get(name string) (Record, bool) {
	if s == nil {
		return Record{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.list {
		if r.Name == name {
			return r, true
		}
	}
	return Record{}, false
}

// Add keeps r, then runs done with the store still held and the list as it
// is now, so a change and what follows it (its event, the tools served) are
// one step. A done that fails undoes the add. done must not call the store.
func (s *Store) Add(r Record, done func([]Record) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, x := range s.list {
		if x.Name == r.Name {
			return ErrExists
		}
	}
	if len(s.list) >= MaxIntegrations {
		return ErrFull
	}
	old := s.list
	next := append(append([]Record(nil), old...), r)
	sort.Slice(next, func(i, j int) bool { return next[i].Name < next[j].Name })
	if err := s.save(next); err != nil {
		return err
	}
	s.list = next
	if done != nil {
		if err := done(append([]Record(nil), s.list...)); err != nil {
			if s.save(old) == nil {
				s.list = old
			}
			return err
		}
	}
	return nil
}

// Remove forgets the integration named name, then runs done as Add does.
func (s *Store) Remove(name string, done func([]Record) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	old := s.list
	var next []Record
	for _, x := range old {
		if x.Name != name {
			next = append(next, x)
		}
	}
	if len(next) == len(old) {
		return ErrNotFound
	}
	if err := s.save(next); err != nil {
		return err
	}
	s.list = next
	if done != nil {
		if err := done(append([]Record(nil), s.list...)); err != nil {
			if s.save(old) == nil {
				s.list = old
			}
			return err
		}
	}
	return nil
}

// Bind binds the integration named name to version of its secret
// (Record.SecretVersion), as a person sets the secret again while it is
// kept: its destination is the same. None of that name is no error.
func (s *Store) Bind(name, version string) error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	next := append([]Record(nil), s.list...)
	found := false
	for i := range next {
		if next[i].Name == name {
			next[i].SecretVersion, found = version, true
		}
	}
	if !found {
		return nil
	}
	if err := s.save(next); err != nil {
		return err
	}
	s.list = next
	return nil
}

// save writes list whole, by rename.
func (s *Store) save(list []Record) error {
	if s.path == "" {
		return nil
	}
	if list == nil {
		list = []Record{}
	}
	b, err := json.MarshalIndent(file{Integrations: list}, "", "  ")
	if err != nil {
		return ErrUnsaved
	}
	tmp, err := os.CreateTemp(filepath.Dir(s.path), ".integrations-*")
	if err != nil {
		return ErrUnsaved
	}
	_, werr := tmp.Write(b)
	cerr := tmp.Close()
	if werr != nil || cerr != nil || os.Rename(tmp.Name(), s.path) != nil {
		_ = os.Remove(tmp.Name())
		return ErrUnsaved
	}
	return nil
}
