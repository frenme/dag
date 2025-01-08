package dag

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"goflow/internal/types"
	"gopkg.in/yaml.v3"
)

type Parser struct{}

func NewParser() *Parser {
	return &Parser{}
}

func (p *Parser) ParseFile(filePath string) (*types.DAG, error) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to read file %s: %w", filePath, err)
	}

	ext := strings.ToLower(filepath.Ext(filePath))
	switch ext {
	case ".yaml", ".yml":
		return p.ParseYAML(data)
	case ".json":
		return p.ParseJSON(data)
	default:
		return nil, fmt.Errorf("unsupported file format: %s", ext)
	}
}

func (p *Parser) ParseYAML(data []byte) (*types.DAG, error) {
	var dag types.DAG
	if err := yaml.Unmarshal(data, &dag); err != nil {
		return nil, fmt.Errorf("failed to parse YAML: %w", err)
	}

	if err := dag.Validate(); err != nil {
		return nil, fmt.Errorf("DAG validation failed: %w", err)
	}

	return &dag, nil
}

func (p *Parser) ParseJSON(data []byte) (*types.DAG, error) {
	var dag types.DAG
	if err := json.Unmarshal(data, &dag); err != nil {
		return nil, fmt.Errorf("failed to parse JSON: %w", err)
	}

	if err := dag.Validate(); err != nil {
		return nil, fmt.Errorf("DAG validation failed: %w", err)
	}

	return &dag, nil
}

func (p *Parser) LoadFromDirectory(dirPath string) ([]*types.DAG, error) {
	var dags []*types.DAG

	err := filepath.Walk(dirPath, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}

		if info.IsDir() {
			return nil
		}

		ext := strings.ToLower(filepath.Ext(path))
		if ext == ".yaml" || ext == ".yml" || ext == ".json" {
			dag, parseErr := p.ParseFile(path)
			if parseErr != nil {
				return fmt.Errorf("failed to parse %s: %w", path, parseErr)
			}
			dags = append(dags, dag)
		}

		return nil
	})

	if err != nil {
		return nil, err
	}

	return dags, nil
}