package com.sportstech.garmin.service.impl;

import java.io.IOException;

import org.apache.http.HttpResponse;
import org.apache.http.client.methods.HttpDelete;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.util.EntityUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sportstech.config.exception.SportstechException;
import com.sportstech.garmin.service.GarminConnectService;
import com.sportstech.model.healthfile.garmin.Garmin;

import lombok.extern.slf4j.Slf4j;
import oauth.signpost.OAuthConsumer;
import oauth.signpost.commonshttp.CommonsHttpOAuthConsumer;
import oauth.signpost.exception.OAuthCommunicationException;
import oauth.signpost.exception.OAuthExpectationFailedException;
import oauth.signpost.exception.OAuthMessageSignerException;

@Slf4j
@Service
public class GarminConnectServiceImpl implements GarminConnectService {

	@Autowired
	private ObjectMapper objectMapper;

	@Value("${garmin.consumer.key}")
	private String consumerKey;

	@Value("${garmin.consumer.secret}")
	private String consumerSecret;

	@Value("${garmin.api.user.id}")
	private String garminUserIdUrl;

	@Value("${garmin.api.delete.registration}")
	private String garminDeleteRegistrationUrl;

	@Override
	public String getGarminUser(Garmin garmin) {

		String userId = null;

		OAuthConsumer consumer = new CommonsHttpOAuthConsumer(consumerKey, consumerSecret);
		consumer.setTokenWithSecret(garmin.getAccessToken(), garmin.getAccessTokenSecret());
		HttpGet request = new HttpGet(garminUserIdUrl);

		try (CloseableHttpClient httpClient = HttpClients.createDefault()) {
			consumer.sign(request);

			HttpResponse response = httpClient.execute(request);
			String jsonResponse = EntityUtils.toString(response.getEntity());
			userId = extractUserId(jsonResponse);
		} catch (OAuthMessageSignerException | OAuthExpectationFailedException | OAuthCommunicationException
				| IOException e) {
			e.printStackTrace();
		}
		return userId;
	}

	@Override
	public String disconnect(Garmin garmin) {
		OAuthConsumer consumer = new CommonsHttpOAuthConsumer(consumerKey, consumerSecret);
		consumer.setTokenWithSecret(garmin.getAccessToken(), garmin.getAccessTokenSecret());

		HttpDelete request = new HttpDelete(garminDeleteRegistrationUrl);

		try (CloseableHttpClient httpClient = HttpClients.createDefault()) {
			consumer.sign(request);

			HttpResponse response = httpClient.execute(request);
			log.info("garmin response : {}", response);
			if (response.getStatusLine().getStatusCode() == 204) {
				return "Success";
			} else {
				log.info("Could not disconnect from garmin : {}", response);
				throw new SportstechException(HttpStatus.BAD_REQUEST, "Could not disconnect from garmin");
			}

		} catch (OAuthMessageSignerException | OAuthExpectationFailedException | OAuthCommunicationException
				| IOException e) {
			e.printStackTrace();
		}
		return "Success";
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
