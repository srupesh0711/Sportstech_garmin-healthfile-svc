package com.sportstech.garmin.service;

import com.sportstech.model.healthfile.garmin.GarminActivities;

public interface WebhookService {

	String getGarminActivities(GarminActivities activities);

}
