ARG BASE_IMAGE
FROM ${BASE_IMAGE}
COPY CompositeApps/*.car ${WSO2_SERVER_HOME}/repository/deployment/server/carbonapps/
COPY resources/wso2carbon.jks ${WSO2_SERVER_HOME}/repository/resources/security/wso2carbon.jks
COPY resources/client-truststore.jks ${WSO2_SERVER_HOME}/repository/resources/security/client-truststore.jks
# COPY libs/*.jar ${WSO2_SERVER_HOME}/lib/

# Copy Kafka SSL PEM certs to fixed path that works in both Docker and Choreo
USER root
RUN mkdir -p /opt/certs/kafka && chown wso2carbon:wso2 /opt/certs/kafka
COPY --chown=wso2carbon:wso2 resources/kafka-secrets/ca.pem /opt/certs/kafka/ca.pem
COPY --chown=wso2carbon:wso2 resources/kafka-secrets/client.pem /opt/certs/kafka/client.pem
USER wso2carbon
