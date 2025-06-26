/*
 * Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: LicenseRef-.amazon.com.-AmznSL-1.0
 * Licensed under the Amazon Software License  https://aws.amazon.com/asl/
 */

package com.amazonaws.services.msf;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonCreator;
import java.io.Serializable;
import java.math.BigDecimal;

public class Stock implements Serializable {
    private static final long serialVersionUID = 1L;

    private String datetime; // ← changed from Instant to String
    
    private String ticker;
    private BigDecimal price;

    // Default constructor for Flink
    public Stock() {}

    @JsonCreator
    public Stock(
            @JsonProperty("datetime") String datetime,
            @JsonProperty("ticker") String ticker,
            @JsonProperty("price") BigDecimal price) {
        this.datetime = datetime;
        this.ticker = ticker;
        this.price = price;
    }

    public String getDatetime() {
        return datetime;
    }

    public void setDatetime(String datetime) {
        this.datetime = datetime;
    }

    public String getTicker() {
        return ticker;
    }

    public void setTicker(String ticker) {
        this.ticker = ticker;
    }

    public BigDecimal getPrice() {
        return price;
    }

    public void setPrice(BigDecimal price) {
        this.price = price;
    }

    @Override
    public String toString() {
        return "Stock{" +
                "datetime='" + datetime + '\'' +
                ", ticker='" + ticker + '\'' +
                ", price=" + price +
                '}';
    }
}
