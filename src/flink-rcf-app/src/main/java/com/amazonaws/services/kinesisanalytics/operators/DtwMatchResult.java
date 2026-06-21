/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */
package com.amazonaws.services.kinesisanalytics.operators;

import java.io.Serializable;

@SuppressWarnings("serial")
public class DtwMatchResult implements Serializable, Comparable<DtwMatchResult> {

	private final String templateId;
	private final String templateName;
	private final String faultType;
	private final double rawDistance;
	private final double likelinessScore;
	private final int rank;
	private final double distanceThreshold;
	private final double likelinessThreshold;
	private final boolean thresholdBreached;
	private final int templateVersion;
	private final String matchInterpretation;
	private final long matchTimestamp;

	public DtwMatchResult(String templateId, String templateName, String faultType, double rawDistance,
			double likelinessScore, int rank, double distanceThreshold, double likelinessThreshold,
			int templateVersion, long matchTimestamp) {
		this.templateId = templateId;
		this.templateName = templateName;
		this.faultType = faultType;
		this.rawDistance = rawDistance;
		this.likelinessScore = likelinessScore;
		this.rank = rank;
		this.distanceThreshold = distanceThreshold;
		this.likelinessThreshold = likelinessThreshold;
		this.templateVersion = templateVersion;
		this.matchTimestamp = matchTimestamp;
		this.thresholdBreached = (rawDistance > 0.0 && rawDistance < distanceThreshold)
				&& (likelinessScore >= likelinessThreshold);
		this.matchInterpretation = buildInterpretation();
	}

	private String buildInterpretation() {
		StringBuilder sb = new StringBuilder();
		sb.append("Template[").append(templateId).append("] ");
		if (rawDistance <= 0.0) {
			sb.append("NO_MATCH(stream length < pattern length)");
		} else if (rawDistance >= distanceThreshold) {
			sb.append("WEAK_MATCH(rawDistance=").append(String.format("%.4f", rawDistance)).append(" >= threshold=")
					.append(distanceThreshold).append(")");
		} else if (likelinessScore < likelinessThreshold) {
			sb.append("LOW_LIKELINESS(score=").append(String.format("%.4f", likelinessScore))
					.append(" < threshold=").append(likelinessThreshold).append(")");
		} else {
			sb.append("STRONG_MATCH(score=").append(String.format("%.4f", likelinessScore)).append(", rank=")
					.append(rank).append(", within thresholds)");
		}
		return sb.toString();
	}

	public String getTemplateId() {
		return templateId;
	}

	public String getTemplateName() {
		return templateName;
	}

	public String getFaultType() {
		return faultType;
	}

	public double getRawDistance() {
		return rawDistance;
	}

	public double getLikelinessScore() {
		return likelinessScore;
	}

	public int getRank() {
		return rank;
	}

	public double getDistanceThreshold() {
		return distanceThreshold;
	}

	public double getLikelinessThreshold() {
		return likelinessThreshold;
	}

	public boolean isThresholdBreached() {
		return thresholdBreached;
	}

	public int getTemplateVersion() {
		return templateVersion;
	}

	public String getMatchInterpretation() {
		return matchInterpretation;
	}

	public long getMatchTimestamp() {
		return matchTimestamp;
	}

	@Override
	public int compareTo(DtwMatchResult other) {
		if (other == null)
			return -1;
		return Double.compare(other.likelinessScore, this.likelinessScore);
	}

	@Override
	public String toString() {
		return "DtwMatchResult{" + "templateId='" + templateId + '\'' + ", templateName='" + templateName + '\''
				+ ", faultType='" + faultType + '\'' + ", rawDistance=" + rawDistance + ", likelinessScore="
				+ likelinessScore + ", rank=" + rank + ", thresholdBreached=" + thresholdBreached
				+ ", interpretation='" + matchInterpretation + '\'' + '}';
	}
}
