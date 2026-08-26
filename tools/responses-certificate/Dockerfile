FROM scratch

COPY --chmod=0555 service.test /service.test

USER 65532:65532
ENTRYPOINT ["/service.test"]
