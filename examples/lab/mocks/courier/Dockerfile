# The courier's mock image: WireMock mappings, data only. In an environment it is FROM scratch and
# mounted read-only as an image volume; the lab copies it in with an init container, which needs a
# shell, so it is built on busybox here.
FROM busybox:1.38-musl@sha256:d08c8fa1bd2ff48a2e28bab531d5076edf66eed42730a526557206210ebe529c
COPY mappings /mocks/default/mappings
