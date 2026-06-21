/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */
package com.amazonaws.services.kinesisanalytics.operators;

import java.io.Serializable;
import java.util.Arrays;

@SuppressWarnings("serial")
public class DtwTemplate implements Serializable {

	private final String templateId;
	private final String templateName;
	private final String faultType;
	private final double[] pattern;
	private final double distanceThreshold;
	private final double likelinessThreshold;
	private final String description;
	private final long createdAt;
	private final int version;

	public DtwTemplate(String templateId, String templateName, String faultType, double[] pattern,
			double distanceThreshold, double likelinessThreshold, String description, int version) {
		this.templateId = templateId;
		this.templateName = templateName;
		this.faultType = faultType;
		this.pattern = Arrays.copyOf(pattern, pattern.length);
		this.distanceThreshold = distanceThreshold;
		this.likelinessThreshold = likelinessThreshold;
		this.description = description;
		this.createdAt = System.currentTimeMillis();
		this.version = version;
	}

	public DtwTemplate(String templateId, String templateName, String faultType, double[] pattern,
			double distanceThreshold, double likelinessThreshold, String description) {
		this(templateId, templateName, faultType, pattern, distanceThreshold, likelinessThreshold, description, 1);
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

	public double[] getPattern() {
		return Arrays.copyOf(pattern, pattern.length);
	}

	public int getPatternLength() {
		return pattern.length;
	}

	public double getDistanceThreshold() {
		return distanceThreshold;
	}

	public double getLikelinessThreshold() {
		return likelinessThreshold;
	}

	public String getDescription() {
		return description;
	}

	public long getCreatedAt() {
		return createdAt;
	}

	public int getVersion() {
		return version;
	}

	@Override
	public String toString() {
		return "DtwTemplate{" + "templateId='" + templateId + '\'' + ", templateName='" + templateName + '\''
				+ ", faultType='" + faultType + '\'' + ", patternLength=" + pattern.length + ", distanceThreshold="
				+ distanceThreshold + ", likelinessThreshold=" + likelinessThreshold + ", version=" + version + '}';
	}
}
