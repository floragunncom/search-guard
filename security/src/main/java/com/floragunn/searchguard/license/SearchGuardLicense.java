/*
 * Copyright 2015-2022 floragunn GmbH
 * 
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * 
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 * 
 */

package com.floragunn.searchguard.license;

import java.io.IOException;
import java.time.LocalDate;
import java.time.Period;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Collectors;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.Version;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;

import com.floragunn.codova.documents.Document;
import com.floragunn.codova.validation.ValidationErrors;
import com.floragunn.codova.validation.errors.InvalidAttributeValue;
import com.floragunn.codova.validation.errors.MissingAttribute;
import com.floragunn.codova.validation.errors.ValidationError;

public final class SearchGuardLicense implements Writeable, Document<SearchGuardLicense> {

    private static final Logger log = LogManager.getLogger(SearchGuardLicense.class);

    private static final DateTimeFormatter DEFAULT_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd").withLocale(Locale.ENGLISH);
    private static final int MAX_ALLOWED_DAYS_BEFORE_START_DAY = 30;

    private String uid;
    private Type type;
    private Feature[] features;
    private String issueDate;
    private String expiryDate;
    private String issuedTo;
    private String issuer;
    private String startDate;
    private Integer majorVersion;
    private String clusterName;
    private int allowedNodeCount;
    // Other threads read msgs (getMsgs(), writeTo(), toBasicObject()) while dynamicValidate() runs. So a list is never
    // modified after dynamicValidate() has assigned it to this field: it builds a new list and replaces the old one.
    private volatile List<String> msgs = new ArrayList<>();
    // The message a trial license was created with. dynamicValidate() rebuilds msgs, so it is also kept here.
    private String trialMsg;
    private long expiresInDays = 0;
    private boolean isExpired = true;
    private boolean valid = true;
    private String action;
    private String prodUsage;

    public static SearchGuardLicense createTrialLicense(String issueDate, String msg) {
        final SearchGuardLicense trialLicense = new SearchGuardLicense("00000000-0000-0000-0000-000000000000", Type.TRIAL, Feature.values(),
                issueDate, addDays(issueDate, 60), "The world", "floragunn GmbH", issueDate, (int) Version.CURRENT.major, "*", Integer.MAX_VALUE);
        if (msg != null) {
            trialLicense.msgs.add(msg);
            trialLicense.trialMsg = msg;
        }
        return trialLicense;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeString(uid);
        out.writeEnum(type);
        out.writeString(issueDate);
        out.writeString(expiryDate);
        out.writeString(issuedTo);
        out.writeString(issuer);
        out.writeString(startDate);
        out.writeOptionalVInt(majorVersion);
        out.writeString(clusterName);
        out.writeInt(allowedNodeCount);
        out.writeStringCollection(msgs);
        out.writeLong(expiresInDays);
        out.writeBoolean(isExpired);
        out.writeBoolean(valid);
        out.writeString(action);
        out.writeString(prodUsage);
        out.writeArray(StreamOutput::writeEnum, features == null ? new Feature[0] : features);
    }

    public SearchGuardLicense(final StreamInput in) throws IOException {
        uid = in.readString();
        type = in.readEnum(Type.class);
        issueDate = in.readString();
        expiryDate = in.readString();
        issuedTo = in.readString();
        issuer = in.readString();
        startDate = in.readString();
        majorVersion = in.readOptionalVInt();
        clusterName = in.readString();
        allowedNodeCount = in.readInt();
        msgs.addAll(in.readCollectionAsImmutableList(StreamInput::readString));
        expiresInDays = in.readLong();
        isExpired = in.readBoolean();
        valid = in.readBoolean();
        action = in.readString();
        prodUsage = in.readString();
        features = in.readArray(new Reader<Feature>() {

            @Override
            public Feature read(StreamInput in) throws IOException {
                return in.readEnum(Feature.class);
            }
        }, Feature[]::new);

    }

    /**
     * Parses a license from a map. Accepts both the format of the signed license key (issued_date, numeric
     * allowed_node_count_per_cluster) and the format produced by toBasicObject() (issue_date, allowed_node_count_per_cluster
     * as a string, possibly "unlimited").
     */
    public SearchGuardLicense(final Map<String, Object> map) {
        this((String) (map == null ? null : map.get("uid")), (map == null ? null : parseType(map.get("type"))),
                (map == null ? null : parseFeatures((List<?>) map.get("features"))),
                (String) (map == null ? null : map.containsKey("issued_date") ? map.get("issued_date") : map.get("issue_date")),
                (String) (map == null ? null : map.get("expiry_date")), (String) (map == null ? null : map.get("issued_to")),
                (String) (map == null ? null : map.get("issuer")), (String) (map == null ? null : map.get("start_date")),
                (map == null ? null : parseInteger(map.get("major_version"))), (String) (map == null ? null : map.get("cluster_name")),
                (map == null ? 0 : parseAllowedNodeCount(map.get("allowed_node_count_per_cluster"))));
    }

    private static Type parseType(Object type) {
        return type != null ? Type.valueOf(String.valueOf(type).toUpperCase()) : null;
    }

    private static Integer parseInteger(Object value) {
        if (value == null) {
            return null;
        } else if (value instanceof Number) {
            return ((Number) value).intValue();
        } else {
            return Integer.parseInt(String.valueOf(value).trim());
        }
    }

    private static int parseAllowedNodeCount(Object value) {
        if (value == null) {
            return 0;
        } else if (value instanceof Number) {
            return ((Number) value).intValue();
        } else if ("unlimited".equalsIgnoreCase(String.valueOf(value).trim())) {
            return Integer.MAX_VALUE;
        } else {
            return Integer.parseInt(String.valueOf(value).trim());
        }
    }

    private final static Feature[] parseFeatures(List<?> featuresAsString) {
        if (featuresAsString == null || featuresAsString.isEmpty()) {
            return new Feature[0];
        }

        List<Feature> retVal = new ArrayList<SearchGuardLicense.Feature>();

        for (Object feature : featuresAsString) {
            try {
                retVal.add(Feature.valueOf(String.valueOf(feature).toUpperCase()));
            } catch (Exception e) {
                //no such feature
            }
        }

        return retVal.toArray(new Feature[0]);
    }

    public SearchGuardLicense(String uid, Type type, Feature[] features, String issueDate, String expiryDate, String issuedTo, String issuer,
            String startDate, Integer majorVersion, String clusterName, int allowedNodeCount) {
        super();
        this.uid = Objects.requireNonNull(uid);
        this.type = Objects.requireNonNull(type);
        this.features = features == null ? new Feature[0] : features.clone();
        this.issueDate = Objects.requireNonNull(issueDate);
        this.expiryDate = Objects.requireNonNull(expiryDate);
        this.issuedTo = Objects.requireNonNull(issuedTo);
        this.issuer = Objects.requireNonNull(issuer);
        this.startDate = Objects.requireNonNull(startDate);
        this.majorVersion = Objects.requireNonNull(majorVersion);
        this.clusterName = Objects.requireNonNull(clusterName);
        this.allowedNodeCount = allowedNodeCount;
    }

    public ValidationErrors staticValidate() {

        ValidationErrors validationErrors = new ValidationErrors();

        final LocalDate today = LocalDate.now();

        if (uid == null || uid.isEmpty()) {
            validationErrors.add(new MissingAttribute("uid"));
        }

        if (type == null) {
            validationErrors.add(new MissingAttribute("type"));
        }

        try {
            parseDate(issueDate);
        } catch (Exception e) {
            log.debug("Cannot parse issue date", e);
            validationErrors.add(new InvalidAttributeValue("issued_date", issueDate, null).cause(e));
        }

        try {
            final LocalDate exd = parseDate(expiryDate);

            if (exd.isBefore(today)) {
                validationErrors.add(new ValidationError(null, "License is expired"));
            } else {
                isExpired = false;
                expiresInDays = diffDays(exd);
            }

        } catch (Exception e) {
            log.debug("Cannot parse expiry date", e);
            validationErrors.add(new InvalidAttributeValue("expiry_date", expiryDate, null).cause(e));
        }

        if (issuedTo == null || issuedTo.isEmpty()) {
            validationErrors.add(new MissingAttribute("issued_to"));
        }

        if (issuer == null || issuer.isEmpty()) {
            validationErrors.add(new MissingAttribute("issuer"));
        }

        try {
            UUID.fromString(uid);
        } catch (Exception e) {
            validationErrors.add(new InvalidAttributeValue("uid", uid, null).cause(e));
        }

        try {
            LocalDate parsedStartDate = parseDate(startDate);
            final LocalDate earliestAllowedStartDate = parsedStartDate.minusDays(MAX_ALLOWED_DAYS_BEFORE_START_DAY);
            if (today.isBefore(earliestAllowedStartDate)) {
                validationErrors.add(new ValidationError("start_date", "License cannot be applied earlier than " + DEFAULT_FORMATTER.format(earliestAllowedStartDate), startDate));
            }
        } catch (Exception e) {
            log.debug("Cannot parse start date", e);
            validationErrors.add(new InvalidAttributeValue("start_date", startDate, null).cause(e));
        }

        if (clusterName == null || clusterName.isEmpty()) {
            validationErrors.add(new MissingAttribute("cluster_name"));
        }

        return validationErrors;
    }

    public ValidationErrors dynamicValidate(ClusterService clusterService) {

        ValidationErrors validationErrors = staticValidate();

        final int numberOfNodes = clusterService.state().getNodes().getSize();

        if (numberOfNodes > allowedNodeCount) {
            validationErrors
                    .add(new ValidationError(null, "Only " + allowedNodeCount + " node(s) allowed but you run " + numberOfNodes + " node(s)"));
        }

        final String nodes = allowedNodeCount > 1500 ? "unlimited" : String.valueOf(allowedNodeCount);

        valid = !validationErrors.hasErrors();

        // Built from scratch on every call, so old errors and an outdated version warning disappear.
        final List<String> newMsgs = new ArrayList<>();

        if (!valid) {
            prodUsage = "No, because the license is not valid.";
            action = "Purchase a license. Visit docs.search-guard.com/latest/search-guard-enterprise-edition or write to <sales@floragunn.com>";

            for (Map.Entry<String, Collection<ValidationError>> entry : validationErrors.getErrors().entrySet()) {
                if (entry.getKey().equals("_")) {
                    newMsgs.addAll(entry.getValue().stream().map((e) -> e.getMessage()).collect(Collectors.toList()));
                } else {
                    newMsgs.addAll(entry.getValue().stream().map((e) -> entry.getKey() + ": " + e.getMessage()).collect(Collectors.toList()));
                }
            }
        } else {
            switch (type) {
            case ACADEMIC:
                prodUsage = "Yes, unlimited clusters with all commercial features and " + nodes
                        + " nodes per cluster for non-commercial academic and scientific use.";
                break;
            case OEM:
                prodUsage = "Yes, for usage with bundled OEM products. Standalone usage is not permitted.";
                break;
            case COMPANY:
                prodUsage = "Yes, unlimited clusters with all commercial features and " + nodes + " nodes per cluster for usage by '" + issuedTo
                        + "'";
                break;
            default:
                prodUsage = "Yes, one cluster with all commercial features and " + nodes + " nodes per cluster.";
                break;
            }
            action = "";

            if (trialMsg != null) {
                newMsgs.add(trialMsg);
            }

            // A license issued for an older Elasticsearch major version stays valid, the user only gets a warning.
            final int nodesMajorVersion = clusterService.state().getNodes().getMaxNodeVersion().major;

            if (majorVersion != null && nodesMajorVersion > majorVersion) {
                newMsgs.add("License is issued for Elasticsearch " + majorVersion + " but the cluster runs Elasticsearch " + nodesMajorVersion);
            }
        }

        msgs = newMsgs;

        return validationErrors;

    }

    public enum Type {
        FULL, SME, SINGLE, ACADEMIC, OEM, TRIAL, COMPANY
    }

    public enum Feature {
        COMPLIANCE
    }

    private static LocalDate parseDate(String date) {
        return LocalDate.parse(date, DEFAULT_FORMATTER);
    }

    private static String addDays(String date, int days) {
        final LocalDate d = parseDate(date);
        return DEFAULT_FORMATTER.format(d.plus(Period.ofDays(days)));
    }

    private static long diffDays(LocalDate to) {
        return ChronoUnit.DAYS.between(LocalDate.now(), to);
    }

    public String getUid() {
        return uid;
    }

    public Type getType() {
        return type;
    }

    public String getIssueDate() {
        return issueDate;
    }

    public String getExpiryDate() {
        return expiryDate;
    }

    public String getIssuedTo() {
        return issuedTo;
    }

    public String getIssuer() {
        return issuer;
    }

    public String getStartDate() {
        return startDate;
    }

    public Integer getMajorVersion() {
        return majorVersion;
    }

    public String getClusterName() {
        return clusterName;
    }

    public List<String> getMsgs() {
        return Collections.unmodifiableList(msgs);
    }

    public long getExpiresInDays() {
        return expiresInDays;
    }

    public boolean isExpired() {
        return isExpired;
    }

    public boolean isValid() {
        return valid;
    }

    public String getAction() {
        return action;
    }

    public String getProdUsage() {
        return prodUsage;
    }

    public int getAllowedNodeCount() {
        return allowedNodeCount;
    }

    public Feature[] getFeatures() {
        return features == null ? null : features.clone();
    }

    public boolean hasFeature(Feature feature) {
        if (features == null || features.length == 0) {
            return false;
        }
        return Arrays.asList(features).contains(feature);
    }

    @Override
    public Object toBasicObject() {
        Map<String, Object> result = new LinkedHashMap<>();

        result.put("uid", getUid());
        result.put("type", type != null ? type.toString() : null);

        if (features != null) {
            result.put("features", Arrays.asList(features).stream().map((e) -> String.valueOf(e)).collect(Collectors.toList()));
        }
        result.put("issue_date", getIssueDate());
        result.put("expiry_date", getExpiryDate());
        result.put("issued_to", getIssuedTo());
        result.put("issuer", getIssuer());
        result.put("start_date", getStartDate());
        result.put("major_version", getMajorVersion());
        result.put("cluster_name", getClusterName());
        result.put("messages", msgs);
        result.put("expiry_in_days", getExpiresInDays());
        result.put("is_expired", isExpired);
        result.put("is_valid", valid);
        result.put("action", action);
        result.put("prod_usage", prodUsage);
        result.put("allowed_node_count_per_cluster", getAllowedNodeCount() > 1500 ? "unlimited" : String.valueOf(getAllowedNodeCount()));

        return result;
    }

    @Override
    public String toString() {
        return "SearchGuardLicense [uid=" + uid + ", type=" + type + ", features=" + Arrays.toString(features) + ", issueDate=" + issueDate
                + ", expiryDate=" + expiryDate + ", issuedTo=" + issuedTo + ", issuer=" + issuer + ", startDate=" + startDate + ", majorVersion="
                + majorVersion + ", clusterName=" + clusterName + ", allowedNodeCount=" + allowedNodeCount + ", msgs=" + msgs + ", expiresInDays="
                + expiresInDays + ", isExpired=" + isExpired + ", valid=" + valid + ", action=" + action + ", prodUsage=" + prodUsage + ", getMsgs()="
                + getMsgs() + ", getExpiresInDays()=" + getExpiresInDays() + ", isExpired()=" + isExpired() + ", isValid()=" + isValid()
                + ", getAction()=" + getAction() + ", getProdUsage()=" + getProdUsage() + "]";
    }

}
