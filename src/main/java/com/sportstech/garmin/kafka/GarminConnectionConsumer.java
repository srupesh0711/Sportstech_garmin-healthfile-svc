package com.sportstech.garmin.kafka;

import java.io.IOException;
import java.util.Optional;

import org.apache.http.HttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.util.EntityUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.rest.webmvc.ResourceNotFoundException;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.JsonNode;
import com.jayway.jsonpath.JsonPath;
import com.sportstech.config.exception.SportstechException;
import com.sportstech.config.kafka.AbstractKafkaConsumer;
import com.sportstech.config.model.Event;
import com.sportstech.garmin.repository.GarminRepository;
import com.sportstech.model.healthfile.garmin.Garmin;

import lombok.extern.slf4j.Slf4j;
import oauth.signpost.OAuthConsumer;
import oauth.signpost.commonshttp.CommonsHttpOAuthConsumer;
import oauth.signpost.exception.OAuthCommunicationException;
import oauth.signpost.exception.OAuthExpectationFailedException;
import oauth.signpost.exception.OAuthMessageSignerException;

@Slf4j
@Component
@KafkaListener(id = "#{'${kafka.consumer.garmin.connection}'}", topics = "#{'${kafka.topic.garmin.connection}'}")
public class GarminConnectionConsumer extends AbstractKafkaConsumer<Garmin> {

	@Value("${garmin.consumer.key}")
	private String consumerKey;

	@Value("${garmin.consumer.secret}")
	private String consumerSecret;

	@Value("${garmin.api.user.id}")
	private String garminUserIdUrl;

	@Autowired
	private GarminRepository garminRepository;

	@Override
	public void handle(Event<Garmin> event) {
		String userId = null;
		Garmin garminData = event.getData();
		Garmin garmin = garminRepository.findById(garminData.getId()).orElseThrow(() -> {
			throw new ResourceNotFoundException();
		});
		OAuthConsumer consumer = new CommonsHttpOAuthConsumer(consumerKey, consumerSecret);
		consumer.setTokenWithSecret(garmin.getAccessToken(), garmin.getAccessTokenSecret());
		log.info("GarminConnectionConsumer : {} : {}", garmin.getAccessToken(), garmin.getAccessTokenSecret());
		HttpGet request = new HttpGet(garminUserIdUrl);

		try {
			// Adding a 10-second delay
			Thread.sleep(10000);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt(); // Restore the interrupted status
			throw new IllegalStateException(e);
		}

		try (CloseableHttpClient httpClient = HttpClients.createDefault()) {
			consumer.sign(request);

			HttpResponse response = httpClient.execute(request);
			String jsonResponse = EntityUtils.toString(response.getEntity());
			log.info("jsonResponse : {}", jsonResponse);
			userId = extractUserId(jsonResponse);
			log.info("userId : {}", userId);
		} catch (OAuthMessageSignerException | OAuthExpectationFailedException | OAuthCommunicationException
				| IOException e) {
			e.printStackTrace();
		}

		Optional<Garmin> device = garminRepository.findByGarminUserIdAndStatus(userId, "ACTIVE");

		if (device.isPresent()) {
			garmin.setStatus("INACTIVE");
			log.error("Device is already connected");
		} else {
			garmin.setGarminUserId(userId);
		}
		log.info("saving garmin");
		garminRepository.save(garmin);

	}

	@Override
	public Garmin convertData(String message) {
		return objectMapper.convertValue(JsonPath.read(message, "$.data"), Garmin.class);
	}

	private String extractUserId(String jsonResponse) {
		try {
			JsonNode rootNode = objectMapper.readTree(jsonResponse);
			return rootNode.path("userId").asText();
		} catch (Exception e) {
			throw new SportstechException(HttpStatus.BAD_REQUEST, e.getMessage());
		}
	}

}
