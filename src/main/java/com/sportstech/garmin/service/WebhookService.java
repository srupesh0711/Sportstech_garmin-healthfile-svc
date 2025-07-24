package com.sportstech.garmin.service;

import com.sportstech.model.healthfile.garmin.GarminActivities;
import com.sportstech.model.healthfile.garmin.GarminDailiesRootObject;
import com.sportstech.model.healthfile.garmin.GarminEpochsRootObject;
import com.sportstech.model.healthfile.garmin.GarminSleepRootObject;

public interface WebhookService {

	String getGarminActivities(GarminActivities activities);

	String getUserDailies(GarminDailiesRootObject garminDailies);

	String getGarminSleepData(GarminSleepRootObject garminSleepData);

	String getGarminEpochs(GarminEpochsRootObject garminEpochs);

}
