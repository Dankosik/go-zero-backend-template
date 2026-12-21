FROM runtime
ARG COMMAND
COPY --chmod=0555 ${COMMAND} /app
USER 65532:65532
ENTRYPOINT ["/app"]
CMD ["-f", "/config/service.yaml"]
