# The courier's mock image: WireMock mappings, data only. In an environment it is FROM scratch and
# mounted read-only as an image volume; the lab copies it in with an init container, which needs a
# shell, so it is built on busybox here.
FROM busybox:1.37-musl@sha256:ab3c17bffe320906cb217e1ef8d840a2c188a4a133b53216f6f10acb6360981d
COPY mappings /mocks/default/mappings
