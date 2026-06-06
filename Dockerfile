FROM eclipse-temurin:17-jre-alpine
WORKDIR /app
COPY target/kafka-event-driven-platform-1.0.0.jar app.jar
EXPOSE 8090
ENTRYPOINT ["java", "-Dspring.profiles.active=docker", "-jar", "app.jar"]