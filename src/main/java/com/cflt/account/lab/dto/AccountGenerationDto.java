package com.cflt.account.lab.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

public class AccountGenerationDto {

    @NotNull
    @Min(1)
    @Max(1000)
    private Integer count = 10;

    public Integer getCount() {
        return count;
    }

    public void setCount(Integer count) {
        this.count = count;
    }
}
