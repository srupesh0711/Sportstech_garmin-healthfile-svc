package com.sportstech.garmin.controller;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.sportstech.config.response.Response;
import com.sportstech.config.response.StandardResponseData;
import com.sportstech.garmin.service.WebhookService;
import com.sportstech.model.healthfile.garmin.GarminActivities;
import com.sportstech.model.healthfile.garmin.GarminDailiesRootObject;
import com.sportstech.model.healthfile.garmin.GarminEpochsRootObject;
import com.sportstech.model.healthfile.garmin.GarminSleepRootObject;

import lombok.extern.slf4j.Slf4j;

@RestController
@RequestMapping("/garmin")
@Slf4j
public class WebhookController {

	@Autowired
	private WebhookService webhookService;

	@PostMapping("/activities")
	public ResponseEntity<StandardResponseData<String>> getFindActivities(@RequestBody GarminActivities request) {
		log.info("post garmin activities : {}", request.toString());
		return Response.standard("Success", HttpStatus.OK, webhookService.getGarminActivities(request));
	}

	@PostMapping("/activity-details")
	public ResponseEntity<StandardResponseData<String>> getFindActivityDetails(@RequestBody Object request) {
		log.info("post garmin activity details : {}", request.toString());
		return Response.standard("Success", HttpStatus.OK, null);
	}

	@PostMapping("/manual/activities")
	public ResponseEntity<StandardResponseData<String>> getManualActivities(@RequestBody Object request) {
		log.info("post garmin manual activities : {}", request.toString());
		return Response.standard("Success", HttpStatus.OK, null);
	}

	@PostMapping("/deregistrations")
	public ResponseEntity<StandardResponseData<String>> userDeregistrations(@RequestBody Object request) {
		log.info("post garmin deregistrations : {}", request.toString());
		return Response.standard("Success", HttpStatus.OK, null);
	}

	@PostMapping("/user/permission")
	public ResponseEntity<StandardResponseData<String>> getUserPermission(@RequestBody Object request) {
		log.info("post garmin user permission : {}", request.toString());
		return Response.standard("Success", HttpStatus.OK, null);
	}

	@PostMapping("/user/dailies")
	public ResponseEntity<StandardResponseData<String>> getDailiesDetails(@RequestBody GarminDailiesRootObject request) {
		log.info("post garmin dailies details : {}", request.toString());
		return Response.standard("Success", HttpStatus.OK, webhookService.getUserDailies(request));
	}

	@PostMapping("/user/epochs")
	public ResponseEntity<StandardResponseData<String>> getEpochsDetails(@RequestBody GarminEpochsRootObject request) {
		log.info("post garmin dailies epochs : {}", request.toString());
		return Response.standard("Success", HttpStatus.OK, webhookService.getGarminEpochs(request));
	}

	@PostMapping("/user/moveiq")
	public ResponseEntity<StandardResponseData<String>> getMoveIq(@RequestBody String request) {
		log.info("post garmin dailies moveiq : {}", request.toString());
		return Response.standard("Success", HttpStatus.OK, null);
	}

	@PostMapping("/user/sleep")
	public ResponseEntity<StandardResponseData<String>> getGarminSLeep(@RequestBody GarminSleepRootObject request) {
		log.info("garmin sleep object : {}", request.toString());
		return Response.standard("Success", HttpStatus.OK, webhookService.getGarminSleepData(request));
	}

}
