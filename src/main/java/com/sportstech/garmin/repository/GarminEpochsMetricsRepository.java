package com.sportstech.garmin.repository;

import java.util.List;
import java.util.Optional;

import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.data.rest.core.annotation.RepositoryRestResource;

import com.sportstech.config.jpa.repository.SportstechRepository;
import com.sportstech.model.healthfile.garmin.GarminEpochsMetrics;

@RepositoryRestResource(exported = false)
public interface GarminEpochsMetricsRepository extends SportstechRepository<GarminEpochsMetrics, Long> {

	@Query(value = "SELECT COUNT(*) > 0 FROM garmin_epochs_metrics WHERE summary_id = :summaryId AND garmin_user_id = :garminUserId", nativeQuery = true)
	boolean checkExistBySummaryIdAndUserId(@Param("summaryId") String summaryId,
			@Param("garminUserId") String garminUserId);

	@Query(value = "SELECT * FROM garmin_epochs_metrics WHERE summary_id = :summaryId AND garmin_user_id = :garminUserId", nativeQuery = true)
	Optional<GarminEpochsMetrics> findBySummaryIdAndUserId(@Param("summaryId") String summaryId,
			@Param("garminUserId") String garminUserId);

	@Query(value = "SELECT * FROM garmin_epochs_metrics WHERE start_time_in_seconds = :startTime AND garmin_user_id = :garminUserId", nativeQuery = true)
	List<GarminEpochsMetrics> findByStartTimeInSecondsAndUserId(@Param("startTime") Long startTime,
			@Param("garminUserId") String garminUserId);

}
