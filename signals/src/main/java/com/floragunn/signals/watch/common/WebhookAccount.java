/*
 * Copyright 2026 floragunn GmbH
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

package com.floragunn.signals.watch.common;

import java.io.IOException;
import java.net.URI;
import java.util.Map;

import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.xcontent.XContentBuilder;

import com.floragunn.codova.validation.ConfigValidationException;
import com.floragunn.codova.validation.ValidatingDocNode;
import com.floragunn.codova.validation.ValidationErrors;
import com.floragunn.signals.accounts.Account;
import com.floragunn.signals.watch.common.HttpRequestConfig.Method;
import com.floragunn.signals.watch.common.auth.Auth;

/**
 * Holds defaults for an HTTP request. A {@link HttpRequestConfig} refers to it with the attribute "account"; each attribute
 * the request defines itself takes precedence, headers are merged per header name.
 */
public class WebhookAccount extends Account {

    public static final String TYPE = "webhook";

    private Method method;
    private URI url;
    private String path;
    private String queryParams;
    private Map<String, String> headers;
    private Auth auth;

    public Method getMethod() {
        return method;
    }

    public URI getUrl() {
        return url;
    }

    public String getPath() {
        return path;
    }

    public String getQueryParams() {
        return queryParams;
    }

    public Map<String, String> getHeaders() {
        return headers;
    }

    public Auth getAuth() {
        return auth;
    }

    @Override
    public SearchSourceBuilder getReferencingWatchesQuery() {
        // HttpRequestConfig is used by webhook actions, http inputs (also nested in actions) and email attachments
        return new SearchSourceBuilder().query(QueryBuilders.multiMatchQuery(getId(), "actions.request.account.keyword",
                "checks.request.account.keyword", "actions.checks.request.account.keyword", "actions.attachments.*.request.account.keyword"));
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field("type", TYPE);
        builder.field("_name", getId());
        if (getTenant() != null) {
            builder.field("_tenant", getTenant());
        }
        if (method != null) {
            builder.field("method", method);
        }
        builder.field("url", url.toString());
        if (path != null) {
            builder.field("path", path);
        }
        if (queryParams != null) {
            builder.field("query_params", queryParams);
        }
        if (!headers.isEmpty()) {
            builder.field("headers", headers);
        }
        if (auth != null) {
            builder.field("auth");
            auth.toXContent(builder, params);
        }
        builder.endObject();
        return builder;
    }

    @Override
    public String getType() {
        return TYPE;
    }

    public static class Factory extends Account.Factory<WebhookAccount> {
        public Factory() {
            super(WebhookAccount.TYPE);
        }

        @Override
        protected WebhookAccount create(String id, ValidatingDocNode vJsonNode, ValidationErrors validationErrors) throws ConfigValidationException {
            WebhookAccount result = new WebhookAccount();
            result.setId(id);
            result.method = vJsonNode.get("method").asEnum(Method.class);
            result.url = vJsonNode.get("url").required().asURI();
            result.path = vJsonNode.get("path").asString();
            result.queryParams = vJsonNode.get("query_params").asString();
            result.headers = HttpRequestConfig.extractHeadersFromDocNode(vJsonNode, validationErrors);
            result.auth = vJsonNode.get("auth").by(Auth::create);

            vJsonNode.checkForUnusedAttributes();

            validationErrors.throwExceptionForPresentErrors();

            return result;
        }

        @Override
        public Class<WebhookAccount> getImplClass() {
            return WebhookAccount.class;
        }
    }
}
