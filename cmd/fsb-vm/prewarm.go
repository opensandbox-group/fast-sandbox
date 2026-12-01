package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"

	"github.com/spf13/cobra"
	"oras.land/oras-go/v2/errdef"
	"oras.land/oras-go/v2/registry/remote/errcode"
)

func newPrewarmCommand() *cobra.Command {
	return &cobra.Command{
		Use:    "prewarm",
		Short:  "Verify and cache OCI template metadata from a reference on stdin",
		Hidden: true,
		Args:   cobra.NoArgs,
		RunE:   runPrewarm,
	}
}

func runPrewarm(cmd *cobra.Command, _ []string) error {
	var template templateFile
	if err := json.NewDecoder(cmd.InOrStdin()).Decode(&template); err != nil {
		return fmt.Errorf("read prewarm input: %w", err)
	}
	if template.Template.Reference == "" {
		return fmt.Errorf("prewarm requires template.reference")
	}
	config, err := parseDockerConfig(template.Template.Auth.DockerAuth)
	if err != nil {
		return err
	}
	ctx := cmd.Context()
	cache := make(manifestCachePolicy)
	if err := cache.resolveTemplate(ctx, &template, config); err != nil {
		return prewarmError("prepare OCI template metadata", err)
	}
	if _, err := cache.resolveImage(ctx, template.rootfsRef(), config); err != nil {
		return prewarmError("prepare OCI rootfs manifest", err)
	}
	if snapfiles := template.snapfilesRef(); snapfiles != "" {
		if _, err := cache.resolveImage(ctx, snapfiles, config); err != nil {
			return prewarmError("prepare OCI snapfiles manifest", err)
		}
	}
	if err := cache.verify(); err != nil {
		return err
	}
	return ctx.Err()
}

func prewarmError(stage string, err error) error {
	// Registry response bodies and request URLs can contain credentials or tokens.
	var response *errcode.ErrorResponse
	var request *url.Error
	switch {
	case errors.As(err, &response):
		return fmt.Errorf("%s: registry HTTP %d", stage, response.StatusCode)
	case errors.Is(err, errdef.ErrNotFound):
		return fmt.Errorf("%s: registry HTTP %d", stage, http.StatusNotFound)
	case errors.As(err, &request):
		return fmt.Errorf("%s: registry request failed", stage)
	default:
		return fmt.Errorf("%s: %w", stage, err)
	}
}
