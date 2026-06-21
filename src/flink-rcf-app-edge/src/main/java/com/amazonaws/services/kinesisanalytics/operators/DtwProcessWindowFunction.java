/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */
package com.amazonaws.services.kinesisanalytics.operators;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.apache.flink.streaming.api.functions.windowing.ProcessAllWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.GlobalWindow;
import org.apache.flink.util.Collector;

import com.amazonaws.services.timestream.TimestreamPoint;
import com.amazonaws.services.timestreamwrite.model.MeasureValueType;

import smile.math.distance.DynamicTimeWarping;

@SuppressWarnings({ "serial" })
public class DtwProcessWindowFunction
		extends ProcessAllWindowFunction<List<TimestreamPoint>, List<TimestreamPoint>, GlobalWindow> {

	private static final int DTW_WARPING_WINDOW = 50;
	private static final String DEFAULT_FACTORY = "test-factory-1";
	private static final String SOURCE_STREAM_NAME = "anomaly_score_stream_11";

	private final DtwTemplateLibrary templateLibrary;

	public DtwProcessWindowFunction() {
		this(DtwTemplateLibrary.createDefaultLibrary());
	}

	public DtwProcessWindowFunction(DtwTemplateLibrary templateLibrary) {
		this.templateLibrary = templateLibrary;
	}

	public DtwTemplateLibrary getTemplateLibrary() {
		return templateLibrary;
	}

	@Override
	public void process(Context context, Iterable<List<TimestreamPoint>> input, Collector<List<TimestreamPoint>> out) {

		final long processingStartTimeNs = System.nanoTime();
		final long processingStartTimeMs = Instant.now().toEpochMilli();

		int count = 0;
		int measureCount = 0;
		String fault = "";
		List<TimestreamPoint> export = new ArrayList<>();
		ArrayList<Double> stream11measuresArr = new ArrayList<>();

		for (List<TimestreamPoint> in : input) {
			measureCount = in.size();
			for (TimestreamPoint inner : in) {
				if (SOURCE_STREAM_NAME.equals(inner.getMeasureName())) {
					stream11measuresArr.add(Double.parseDouble(inner.getMeasureValue()));
				}
				if ("faultNumber".equals(inner.getMeasureName())) {
					fault = inner.getMeasureValue();
				}
			}
		}

		System.out.println("[DtwProcessWindowFunction] Stream11-measure count in window: " + stream11measuresArr.size()
				+ ", MeasureCount: " + measureCount + ", Template library version: " + templateLibrary.getLibraryVersion()
				+ ", Template count: " + templateLibrary.getTemplateCount());

		double[] stream11measures = new double[stream11measuresArr.size()];
		for (double val : stream11measuresArr) {
			stream11measures[count] = val;
			count++;
		}

		final int streamLength = stream11measures.length;
		List<DtwMatchResult> matchResults = runMultiTemplateMatching(stream11measures, processingStartTimeMs);
		Collections.sort(matchResults);

		List<DtwMatchResult> rankedResults = assignRanks(matchResults);

		emitLikelinessMetrics(rankedResults, export, processingStartTimeMs);
		emitRankingMetrics(rankedResults, export, processingStartTimeMs);
		emitInterpretationMetrics(rankedResults, export, processingStartTimeMs);

		final long processingEndTimeNs = System.nanoTime();
		final long processingDurationNs = processingEndTimeNs - processingStartTimeNs;
		final double processingDurationMs = processingDurationNs / 1_000_000.0;

		emitPerformanceMetrics(processingDurationMs, streamLength, rankedResults, export, processingStartTimeMs);
		emitLibraryMetadataMetrics(export, processingStartTimeMs);

		out.collect(export);

		System.out.println("[DtwProcessWindowFunction] FaultLabel: " + fault + ", StreamLength: " + streamLength
				+ ", ProcessingTime_ms: " + String.format("%.3f", processingDurationMs));
		for (DtwMatchResult r : rankedResults) {
			System.out.println("  -> Rank#" + r.getRank() + " " + r.getMatchInterpretation());
		}
	}

	private List<DtwMatchResult> runMultiTemplateMatching(double[] streamMeasures, long matchTimestamp) {
		List<DtwTemplate> templates = templateLibrary.getTemplates();
		List<DtwMatchResult> results = new ArrayList<>(templates.size());

		for (DtwTemplate tpl : templates) {
			double rawDistance = 0.0;
			double[] pattern = tpl.getPattern();
			if (streamMeasures.length >= pattern.length) {
				rawDistance = DynamicTimeWarping.d(pattern, streamMeasures, DTW_WARPING_WINDOW);
			}

			double likelinessScore = 0.0;
			if (rawDistance > 0.0 && rawDistance < tpl.getDistanceThreshold()) {
				likelinessScore = 1.0 / rawDistance * 100.0;
			}

			results.add(new DtwMatchResult(tpl.getTemplateId(), tpl.getTemplateName(), tpl.getFaultType(), rawDistance,
					likelinessScore, 0, tpl.getDistanceThreshold(), tpl.getLikelinessThreshold(), tpl.getVersion(),
					matchTimestamp));
		}

		return results;
	}

	private List<DtwMatchResult> assignRanks(List<DtwMatchResult> sortedResults) {
		List<DtwMatchResult> ranked = new ArrayList<>(sortedResults.size());
		int rank = 1;
		for (DtwMatchResult r : sortedResults) {
			ranked.add(new DtwMatchResult(r.getTemplateId(), r.getTemplateName(), r.getFaultType(), r.getRawDistance(),
					r.getLikelinessScore(), rank, r.getDistanceThreshold(), r.getLikelinessThreshold(),
					r.getTemplateVersion(), r.getMatchTimestamp()));
			rank++;
		}
		return ranked;
	}

	private void emitLikelinessMetrics(List<DtwMatchResult> rankedResults, List<TimestreamPoint> export,
			long timestampMs) {
		for (DtwMatchResult result : rankedResults) {
			String metricName = "fault_likeliness_" + result.getTemplateId();
			TimestreamPoint p = buildMetricPoint(metricName, String.valueOf(result.getLikelinessScore()),
					MeasureValueType.DOUBLE, timestampMs);
			p.addDimension("template_id", result.getTemplateId());
			p.addDimension("template_name", result.getTemplateName());
			p.addDimension("fault_type", result.getFaultType());
			p.addDimension("template_version", String.valueOf(result.getTemplateVersion()));
			p.addDimension("rank", String.valueOf(result.getRank()));
			export.add(p);

			String rawDistName = "dtw_raw_distance_" + result.getTemplateId();
			TimestreamPoint dp = buildMetricPoint(rawDistName, String.valueOf(result.getRawDistance()),
					MeasureValueType.DOUBLE, timestampMs);
			dp.addDimension("template_id", result.getTemplateId());
			dp.addDimension("template_name", result.getTemplateName());
			dp.addDimension("fault_type", result.getFaultType());
			dp.addDimension("template_version", String.valueOf(result.getTemplateVersion()));
			export.add(dp);
		}
	}

	private void emitRankingMetrics(List<DtwMatchResult> rankedResults, List<TimestreamPoint> export,
			long timestampMs) {
		if (rankedResults.isEmpty())
			return;

		DtwMatchResult topMatch = rankedResults.get(0);

		TimestreamPoint topRankId = buildMetricPoint("dtw_top_match_template_id", topMatch.getTemplateId(),
				MeasureValueType.VARCHAR, timestampMs);
		topRankId.addDimension("top_template_name", topMatch.getTemplateName());
		topRankId.addDimension("top_fault_type", topMatch.getFaultType());
		topRankId.addDimension("threshold_breached", String.valueOf(topMatch.isThresholdBreached()));
		export.add(topRankId);

		TimestreamPoint topRankScore = buildMetricPoint("dtw_top_match_score",
				String.valueOf(topMatch.getLikelinessScore()), MeasureValueType.DOUBLE, timestampMs);
		topRankScore.addDimension("template_id", topMatch.getTemplateId());
		topRankScore.addDimension("template_name", topMatch.getTemplateName());
		export.add(topRankScore);

		int breachCount = 0;
		for (DtwMatchResult r : rankedResults) {
			if (r.isThresholdBreached())
				breachCount++;
		}
		TimestreamPoint breachCountPt = buildMetricPoint("dtw_threshold_breach_count", String.valueOf(breachCount),
				MeasureValueType.BIGINT, timestampMs);
		export.add(breachCountPt);

		if (topMatch.isThresholdBreached()) {
			TimestreamPoint alertPt = buildMetricPoint(
					"dtw_alert_" + topMatch.getFaultType() + "_" + topMatch.getTemplateId(),
					String.valueOf(topMatch.getLikelinessScore()), MeasureValueType.DOUBLE, timestampMs);
			alertPt.addDimension("template_id", topMatch.getTemplateId());
			alertPt.addDimension("template_name", topMatch.getTemplateName());
			alertPt.addDimension("fault_type", topMatch.getFaultType());
			alertPt.addDimension("alert_level", topMatch.getLikelinessScore() > 50.0 ? "CRITICAL"
					: topMatch.getLikelinessScore() > 20.0 ? "WARNING" : "INFO");
			export.add(alertPt);
		}
	}

	private void emitInterpretationMetrics(List<DtwMatchResult> rankedResults, List<TimestreamPoint> export,
			long timestampMs) {
		for (DtwMatchResult result : rankedResults) {
			String metricName = "dtw_match_interpretation_" + result.getTemplateId();
			TimestreamPoint p = buildMetricPoint(metricName, result.getMatchInterpretation(),
					MeasureValueType.VARCHAR, timestampMs);
			p.addDimension("template_id", result.getTemplateId());
			p.addDimension("template_name", result.getTemplateName());
			p.addDimension("fault_type", result.getFaultType());
			p.addDimension("rank", String.valueOf(result.getRank()));
			p.addDimension("threshold_breached", String.valueOf(result.isThresholdBreached()));
			export.add(p);
		}
	}

	private void emitPerformanceMetrics(double processingDurationMs, int streamLength,
			List<DtwMatchResult> rankedResults, List<TimestreamPoint> export, long timestampMs) {

		TimestreamPoint procTime = buildMetricPoint("dtw_processing_duration_ms",
				String.valueOf(processingDurationMs), MeasureValueType.DOUBLE, timestampMs);
		procTime.addDimension("template_count", String.valueOf(templateLibrary.getTemplateCount()));
		procTime.addDimension("stream_length", String.valueOf(streamLength));
		export.add(procTime);

		TimestreamPoint streamLenPt = buildMetricPoint("dtw_input_stream_length", String.valueOf(streamLength),
				MeasureValueType.BIGINT, timestampMs);
		export.add(streamLenPt);

		TimestreamPoint tplCountPt = buildMetricPoint("dtw_template_count",
				String.valueOf(templateLibrary.getTemplateCount()), MeasureValueType.BIGINT, timestampMs);
		export.add(tplCountPt);

		long avgMatchNs = rankedResults.isEmpty() ? 0L
				: (long) ((processingDurationMs * 1_000_000.0) / rankedResults.size());
		TimestreamPoint avgMatchPt = buildMetricPoint("dtw_avg_match_per_template_ns", String.valueOf(avgMatchNs),
				MeasureValueType.BIGINT, timestampMs);
		avgMatchPt.addDimension("template_count", String.valueOf(templateLibrary.getTemplateCount()));
		export.add(avgMatchPt);
	}

	private void emitLibraryMetadataMetrics(List<TimestreamPoint> export, long timestampMs) {
		TimestreamPoint libVer = buildMetricPoint("dtw_library_version", templateLibrary.getLibraryVersion(),
				MeasureValueType.VARCHAR, timestampMs);
		export.add(libVer);

		TimestreamPoint lastUpdate = buildMetricPoint("dtw_library_last_update_ms",
				String.valueOf(templateLibrary.getLastUpdateTime()), MeasureValueType.BIGINT, timestampMs);
		export.add(lastUpdate);
	}

	private TimestreamPoint buildMetricPoint(String measureName, String measureValue,
			MeasureValueType measureValueType, long timestampMs) {
		TimestreamPoint p = new TimestreamPoint();
		p.setMeasureName(measureName);
		p.setMeasureValue(measureValue);
		p.setMeasureValueType(measureValueType);
		p.setTime(timestampMs);
		p.setTimeUnit("MILLISECONDS");
		p.addDimension("factory", DEFAULT_FACTORY);
		return p;
	}
}
