package com.shopee.map.fusion;

import com.amazonaws.ClientConfiguration;
import com.amazonaws.Protocol;
import com.amazonaws.auth.AWSCredentials;
import com.amazonaws.auth.BasicAWSCredentials;
import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.AmazonS3Client;
import com.amazonaws.services.s3.S3ClientOptions;
import com.amazonaws.services.s3.model.GetObjectRequest;
import com.amazonaws.services.s3.model.S3Object;
import com.amazonaws.services.s3.model.S3ObjectInputStream;
import com.google.gson.stream.JsonReader;
import com.shopee.map.utils.GsonUtil;
import java.io.*;

public class S3Util {
    private static AmazonS3 con = null;
    private static final String bucketName = "map-poi";
    private static final String configObjectKey = "junqi.ge/datasource_priority.json";
    private static final String accessKey = "junqi.ge";
    private static final String secretKey = "ka6bCj1YsLPa";
    private static final String endpoint =  "https://s3g.data-infra.shopee.io";
    static {
        AWSCredentials credentials = new BasicAWSCredentials(accessKey, secretKey);
        ClientConfiguration clientConfig = new ClientConfiguration();
        clientConfig.setDisableHostPrefixInjection(true);
        clientConfig.setProtocol(Protocol.HTTP);
        con =  new AmazonS3Client(credentials, clientConfig);
        con.setEndpoint(endpoint);
        S3ClientOptions options = new S3ClientOptions();
        options.setPathStyleAccess(true);
        con.setS3ClientOptions(options);
    }
     private static<T> T getS3JsonObject(String objectKey,Class<T> cls){
         S3Object object = con.getObject(new GetObjectRequest(bucketName, objectKey));
         S3ObjectInputStream input = object.getObjectContent();
         return GsonUtil.StreamGsonToBean(new JsonReader(new InputStreamReader(input)),cls);
     }
     public static DynamicConfig getDynamicConfig(){
         return getS3JsonObject(configObjectKey,DynamicConfig.class);
     }
}