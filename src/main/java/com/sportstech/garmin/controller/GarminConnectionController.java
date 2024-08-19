package com.sportstech.garmin.controller;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;

import com.sportstech.config.language.SystemMessageHandler;
import com.sportstech.config.language.util.SystemMessageCodeConstants;
import com.sportstech.config.language.util.SystemMessageScopeConstants;
import com.sportstech.config.response.MobileResponseData;
import com.sportstech.config.response.Response;
import com.sportstech.garmin.service.GarminConnectService;
import com.sportstech.model.healthfile.garmin.Garmin;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Controller
public class GarminConnectionController {

	@Autowired
	private GarminConnectService garminConnectService;

	@Autowired
	private SystemMessageHandler systemMessageHandler;

	@GetMapping(value = { "/garmin" })
	public String loadSuccessPage() {
		return "garmin.html";
	}

	@PostMapping(value = { "/garmin/connect" })
	public ResponseEntity<MobileResponseData<String>> connectGarmin(@RequestBody Garmin garmin) {
		return Response
				.standardMobile(
						systemMessageHandler
								.getSystemMessage(SystemMessageCodeConstants.SUCCESS, SystemMessageScopeConstants.GLOBAL).getBody(),
						HttpStatus.OK, garminConnectService.getGarminUser(garmin), null);
	}

	@PostMapping(value = { "/garmin/disconnect" })
	public ResponseEntity<MobileResponseData<String>> disconnectGarmin(@RequestBody Garmin garmin) {
		log.info("disconnection triggered");
		return Response
				.standardMobile(
						systemMessageHandler
								.getSystemMessage(SystemMessageCodeConstants.SUCCESS, SystemMessageScopeConstants.GLOBAL).getBody(),
						HttpStatus.OK, garminConnectService.disconnect(garmin), null);
	}

}
