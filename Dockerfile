FROM eclipse-temurin:17-jdk-focal
VOLUME /tmp
ENV PROFILE=dev
COPY target/springbootApp.jar springbootApp.jar
ENTRYPOINT ["java", "-jar", "-Dspring.profiles.active=${PROFILE}", "-Dserver.port=8080", "/springbootApp.jar"]
