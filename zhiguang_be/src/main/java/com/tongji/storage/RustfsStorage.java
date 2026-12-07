package com.tongji.storage;

import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;

import java.io.InputStream;
import java.net.URI;
import java.time.Duration;

@Service
@ConditionalOnProperty(name = "rustfs.enabled", havingValue = "true")
class RustfsStorage {
    private final String bucket;
    private final String objectUrlPrefix;
    private final S3Client client;
    private final S3Presigner browserSigner;
    private final S3Presigner internalSigner;

    RustfsStorage(@Value("${RUSTFS_ENDPOINT}") URI endpoint,
                  @Value("${RUSTFS_BROWSER_ENDPOINT}") URI browserEndpoint,
                  @Value("${RUSTFS_ACCESS_KEY}") String accessKey,
                  @Value("${RUSTFS_SECRET_KEY}") String secretKey,
                  @Value("${RUSTFS_BUCKET}") String bucket) {
        this.bucket = bucket;
        this.objectUrlPrefix = browserEndpoint.toString().replaceAll("/$", "") + "/" + bucket + "/";
        var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create(accessKey, secretKey));
        var configuration = S3Configuration.builder().pathStyleAccessEnabled(true).build();
        client = S3Client.builder().endpointOverride(endpoint).region(Region.US_EAST_1)
                .credentialsProvider(credentials).serviceConfiguration(configuration).build();
        browserSigner = createSigner(browserEndpoint, credentials, configuration);
        internalSigner = createSigner(endpoint, credentials, configuration);
    }

    private S3Presigner createSigner(URI endpoint, StaticCredentialsProvider credentials,
                                     S3Configuration configuration) {
        return S3Presigner.builder().endpointOverride(endpoint).region(Region.US_EAST_1)
                .credentialsProvider(credentials).serviceConfiguration(configuration).build();
    }

    String objectUrl(String key) {
        return objectUrlPrefix + key;
    }

    void put(String key, String contentType, InputStream stream, long size) {
        client.putObject(putRequest(key, contentType), RequestBody.fromInputStream(stream, size));
    }

    String presignPut(String key, String contentType, int seconds) {
        return browserSigner.presignPutObject(request -> request
                .signatureDuration(Duration.ofSeconds(seconds))
                .putObjectRequest(putRequest(key, contentType))).url().toString();
    }

    String signContentUrl(String url, String postId, boolean internal) {
        if (url == null || !url.startsWith(objectUrlPrefix)) {
            return url;
        }
        String key = url.substring(objectUrlPrefix.length());
        if (!isContentKey(postId, key)) {
            return null;
        }
        S3Presigner signer = internal ? internalSigner : browserSigner;
        return signer.presignGetObject(request -> request.signatureDuration(Duration.ofMinutes(10))
                .getObjectRequest(GetObjectRequest.builder().bucket(bucket).key(key).build()))
                .url().toString();
    }

    boolean isContentKey(String postId, String key) {
        String prefix = "posts/" + postId + "/content";
        return key.startsWith(prefix) && key.substring(prefix.length()).matches("\\.[a-zA-Z0-9]{1,12}");
    }

    private PutObjectRequest putRequest(String key, String contentType) {
        return PutObjectRequest.builder().bucket(bucket).key(key).contentType(contentType).build();
    }

    @PreDestroy
    void close() {
        internalSigner.close();
        browserSigner.close();
        client.close();
    }
}
