use super::content::native_json;
use google_cloud_aiplatform_v1::model::{
    FunctionCallingConfig, FunctionDeclaration, GenerateContentRequest, Tool, ToolConfig,
    function_calling_config::Mode,
};
use muxwing_core::{
    protocol::chat::{
        FunctionChoice, FunctionDefinition, FunctionTool, ToolChoice, ToolChoiceMode,
    },
    providers::AdapterError,
};

pub(super) fn apply(
    tools: Option<Vec<FunctionTool>>,
    functions: Option<Vec<FunctionDefinition>>,
    choice: Option<ToolChoice>,
    legacy_choice: Option<FunctionChoice>,
    native: &mut GenerateContentRequest,
) -> Result<(), AdapterError> {
    if (tools.is_some() && functions.is_some()) || (choice.is_some() && legacy_choice.is_some()) {
        return Err(AdapterError::InvalidRequest);
    }
    let functions = tools
        .map(|v| v.into_iter().map(|v| v.function).collect())
        .or(functions)
        .unwrap_or_default();
    let declarations = functions
        .into_iter()
        .map(declaration)
        .collect::<Result<Vec<_>, _>>()?;
    let config = match (choice, legacy_choice) {
        (Some(ToolChoice::Mode(mode)), _) | (_, Some(FunctionChoice::Mode(mode))) => {
            Some(FunctionCallingConfig::new().set_mode(match mode {
                ToolChoiceMode::Auto => Mode::Auto,
                ToolChoiceMode::None => Mode::None,
                ToolChoiceMode::Required => Mode::Any,
            }))
        }
        (Some(ToolChoice::Named(named)), _) => {
            Some(named_config(named.function.name, &declarations)?)
        }
        (_, Some(FunctionChoice::Named(named))) => Some(named_config(named.name, &declarations)?),
        _ => None,
    };
    if !declarations.is_empty() {
        native.tools = vec![Tool::new().set_function_declarations(declarations)];
    }
    native.tool_config = config.map(|config| ToolConfig::new().set_function_calling_config(config));
    Ok(())
}

fn named_config(
    name: String,
    declarations: &[FunctionDeclaration],
) -> Result<FunctionCallingConfig, AdapterError> {
    if !declarations.iter().any(|v| v.name == name) {
        return Err(AdapterError::InvalidRequest);
    }
    Ok(FunctionCallingConfig::new()
        .set_mode(Mode::Any)
        .set_allowed_function_names([name]))
}

fn declaration(function: FunctionDefinition) -> Result<FunctionDeclaration, AdapterError> {
    if function.name.is_empty() {
        return Err(AdapterError::InvalidRequest);
    }
    if function.strict == Some(true) {
        return Err(AdapterError::UnsupportedParameter(
            "Google function calling does not guarantee OpenAI strict tool validation",
        ));
    }
    let mut native = FunctionDeclaration::new().set_name(function.name);
    native.description = function.description.unwrap_or_default();
    if let Some(parameters) = function.parameters {
        if !parameters.is_object() {
            return Err(AdapterError::InvalidRequest);
        }
        native.parameters_json_schema = Some(native_json(parameters)?);
    }
    Ok(native)
}
