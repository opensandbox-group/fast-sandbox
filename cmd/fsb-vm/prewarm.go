package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"

	"github.com/spf13/cobra"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/errdef"
	"oras.land/oras-go/v2/registry/remote/errcode"
)

func newPrewarmCommand() *cobra.Command {
	return &cobra.Command{
		Use:    "prewarm",
		Short:  "Verify and cache OverlayBD template metadata from a reference on stdin",
		Hidden: true,
		Args:   cobra.NoArgs,
		RunE:   runPrewarm,
	}
}

func runPrewarm(cmd *cobra.Command, _ []string) error {
	var template templateFile
	if err := json.NewDecoder(cmd.InOrStdin()).Decode(&template); err != nil {
		return errors.New("read prewarm input: invalid template JSON")
	}
	if template.Template.Reference == "" {
		return fmt.Errorf("prewarm requires template.reference")
	}
	config, err := parseDockerConfig(template.Template.Auth.DockerAuth)
	if err != nil {
		return errors.New("parse dockerAuth: invalid Docker authentication configuration")
	}
	ctx := cmd.Context()
	cache := make(manifestCachePolicy)
	if err := cache.resolveTemplate(ctx, &template, config); err != nil {
		return prewarmError("prepare OverlayBD template metadata", err)
	}
	if _, err := cache.resolveImage(ctx, template.rootfsRef(), config); err != nil {
		return prewarmError("prepare OverlayBD rootfs manifest", err)
	}
	if snapfiles := template.snapfilesRef(); snapfiles != "" {
		if _, err := cache.resolveImage(ctx, snapfiles, config); err != nil {
			return prewarmError("prepare OverlayBD snapfiles manifest", err)
		}
	}
	if err := cache.commit(ctx); err != nil {
		return err
	}
	return ctx.Err()
}

func prewarmError(stage string, err error) error {
	// Registry errors can contain credentials, including in untyped errors
	// from ORAS after a redirect. Only emit fixed summaries and HTTP codes.
	var response *errcode.ErrorResponse
	var request *url.Error
	switch {
	case errors.As(err, &response):
		return fmt.Errorf("%s: registry HTTP %d", stage, response.StatusCode)
	case errors.Is(err, errdef.ErrNotFound):
		return fmt.Errorf("%s: registry HTTP %d", stage, http.StatusNotFound)
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("%s: %w", stage, context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("%s: %w", stage, context.DeadlineExceeded)
	case errors.As(err, &request):
		return fmt.Errorf("%s: registry request failed", stage)
	case errors.Is(err, errManifestSize):
		return fmt.Errorf("%s: %w", stage, errManifestSize)
	case errors.Is(err, content.ErrMismatchedDigest):
		return fmt.Errorf("%s: %w", stage, content.ErrMismatchedDigest)
	default:
		return fmt.Errorf("%s: could not read or validate OverlayBD metadata", stage)
	}
}
