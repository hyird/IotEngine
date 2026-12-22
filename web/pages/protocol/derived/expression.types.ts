export interface ExpressionValidateRequest {
    expression: string;
    variables: string[];
}

export interface ExpressionTestRequest {
    expression: string;
    inputs: { alias: string; value: number }[];
    unit: string;
    unitRules: { condition: string; unit: string }[];
}

/** requiredFunctionLevel：公式（含单位条件）所需的公式函数级别，2 为扩展函数库。 */
export interface ExpressionTestResult {
    value: number;
    unit: string;
    matchedRule: number;
    requiredFunctionLevel: number;
}

export interface ExpressionValidateResult {
    requiredFunctionLevel: number;
}
