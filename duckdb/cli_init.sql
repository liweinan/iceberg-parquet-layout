-- Run before an interactive shell or a tour. The extensions were installed
-- while the image was built, so INSTALL hits the local cache. The container
-- has no HTTP proxy and must not download them again.
INSTALL httpfs;
LOAD httpfs;
INSTALL iceberg;
LOAD iceberg;

SET TimeZone = 'UTC';

-- Path-style HTTP to the MinIO service on the compose network.
-- admin/password is the lab root pair from docker-compose.yml.
CREATE OR REPLACE SECRET minio (
    TYPE S3,
    KEY_ID 'admin',
    SECRET 'password',
    REGION 'us-east-1',
    ENDPOINT 'minio:9000',
    URL_STYLE 'path',
    USE_SSL false
);
