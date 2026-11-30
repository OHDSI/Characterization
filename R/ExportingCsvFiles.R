addDbAndSettings <- function(
    andromeda,
    databaseId,
    settingId
){

  # add databaseId and settingsId
  for(tableName in names(andromeda)){

    nrow <- andromeda[[tableName]] %>% dplyr::count() %>% dplyr::pull()
    # add database and setting ids
    if(nrow > 0){
      andromeda[[tableName]] <- andromeda[[tableName]] %>% dplyr::mutate(
        databaseId = !!databaseId,
        settingId = !!settingId
      )

    } else{
      andromeda[[tableName]] <- andromeda[[tableName]] %>% dplyr::mutate(
        databaseId = NA,
        settingId = NA
      )
    }
  }

  return(andromeda)

}


# this function saves the resulting Andromeda files
saveCharacterizationAndromeda <- function(
    andromeda,
    outputFolder
){

  saveLocation <- outputFolder
  if (!dir.exists(saveLocation)) {
    dir.create(saveLocation, recursive = TRUE)
  }

  # then save the Andromeda object
  Andromeda::saveAndromeda(
    andromeda = andromeda,
    fileName = file.path(saveLocation, 'result'),
    maintainConnection = FALSE,
    overwrite = TRUE
    )
}


checkExport <- function(outputDirectory){
  return(file.exists(file.path(outputDirectory,'export-complete.txt')))
}

confirmExport <- function(outputDirectory){
  utils::write.table(x = '', file = file.path(outputDirectory,'export-complete.txt'))
}

# Each CSV row defines a rule. When any of its pipe-separated count columns
# meets the test, all counts in that rule are replaced with -minCellCount.
# Dependent columns are blanked when the rule matches or when the single
# count remains negative after censoring, as specified by blank_when.
loadResultsCensoringRules <- function(
    rulesFile = system.file("settings", "resultsCensoringRules.csv",
                            package = "Characterization", mustWork = TRUE)
) {
  rules <- utils::read.csv(rulesFile, colClasses = "character", na.strings = character())
  requiredFields <- c("table_name", "count_columns", "censor_when", "blank_columns", "blank_when")
  if (nrow(rules) == 0L || !setequal(names(rules), requiredFields) || anyDuplicated(names(rules))) {
    stop("resultsCensoringRules.csv must contain rules with columns: ",
         paste(requiredFields, collapse = ", "), call. = FALSE)
  }

  spec <- utils::read.csv(
    system.file("settings", "resultsDataModelSpecification.csv",
                package = "Characterization", mustWork = TRUE)
  )
  schema <- split(spec$column_name, spec$table_name)

  countColumns <- strsplit(rules$count_columns, "|", fixed = TRUE)
  blankColumns <- strsplit(rules$blank_columns, "|", fixed = TRUE)
  parsedRules <- lapply(seq_len(nrow(rules)), function(i) {
    table <- rules$table_name[[i]]
    counts <- countColumns[[i]]
    blank <- blankColumns[[i]]
    censorWhen <- rules$censor_when[[i]]
    blankWhen <- rules$blank_when[[i]]
    context <- sprintf("resultsCensoringRules.csv row %d (%s): ", i + 1L, table)

    if (!table %in% names(schema)) {
      stop(context, "unknown table", call. = FALSE)
    }
    if (!length(counts) || !censorWhen %in% c(
      "below_minimum", "nonzero_below_minimum", "positive_below_minimum"
    )) {
      stop(context, "expected count columns and a valid censor_when", call. = FALSE)
    }
    validBlankWhen <- if (length(blank)) c("rule_matches", "post_censor_count_negative") else ""
    if (!blankWhen %in% validBlankWhen ||
        (blankWhen == "post_censor_count_negative" && length(counts) != 1L)) {
      stop(context, "invalid blank_when for the specified count and blank columns", call. = FALSE)
    }
    unknownColumns <- setdiff(c(counts, blank), schema[[table]])
    if (length(unknownColumns)) {
      stop(context, "unknown columns: ", paste(unknownColumns, collapse = ", "), call. = FALSE)
    }
    list(countColumns = counts, censorWhen = censorWhen, blankColumns = blank, blankWhen = blankWhen)
  })

  rulesByTable <- split(parsedRules, rules$table_name)
  for (table in names(rulesByTable)) {
    counts <- unlist(lapply(rulesByTable[[table]], `[[`, "countColumns"), use.names = FALSE)
    blank <- unlist(lapply(rulesByTable[[table]], `[[`, "blankColumns"), use.names = FALSE)
    if (anyDuplicated(counts) || any(counts %in% blank)) {
      stop("resultsCensoringRules.csv: overlapping count rules for ", table, call. = FALSE)
    }
  }
  return(rulesByTable)
}

# Resolve the CSV's snake-case names to the stored DuckDB column names.
bindCensoringRules <- function(rules, sourceColumns, tableName, jobName) {
  rules <- Filter(function(rule) {
    any(c(rule$countColumns, rule$blankColumns) %in% names(sourceColumns))
  }, rules)

  lapply(rules, function(rule) {
    missingCounts <- setdiff(rule$countColumns, names(sourceColumns))
    if (length(missingCounts)) {
      context <- if (is.null(jobName)) tableName else sprintf("%s from job %s", tableName, jobName)
      stop("Cannot censor ", context, ": missing count columns: ",
           paste(missingCounts, collapse = ", "), call. = FALSE)
    }
    rule$countColumns <- unname(sourceColumns[rule$countColumns])
    rule$blankColumns <- unname(sourceColumns[intersect(rule$blankColumns, names(sourceColumns))])
    rule
  })
}

# columns written with a fixed 10 decimals
csvFixedDecimalColumns <- list(
  incidenceSummary = c("incidenceRateP100py", "incidenceProportionP100p")
)

# builds the SQL expression that exports one column. The output mirrors the R
# export: counts as integers, rates with a fixed 10 decimals, censoring applied
# before the rates that depend on it are blanked.
csvColumnExpression <- function(tableName, columnName, columnType, minCellCount, rules) {
  quote <- function(column) paste0('"', column, '"')
  quoted <- quote(columnName)
  minValue <- format(minCellCount, scientific = FALSE, trim = TRUE)

  testSql <- function(column, test) {
    q <- quote(column)
    switch(
      test,
      below_minimum = sprintf("%s < %s", q, minValue),
      nonzero_below_minimum = sprintf("%s < %s AND %s <> 0", q, minValue, q),
      positive_below_minimum = sprintf("%s < %s AND %s > 0", q, minValue, q)
    )
  }

  # true when the rule censors the row; a NULL count is never censored
  ruleCondition <- function(rule) {
    paste0(
      "(",
      paste0(
        "(", vapply(rule$countColumns, testSql, character(1), test = rule$censorWhen), ")",
        collapse = " OR "
      ),
      ")"
    )
  }

  # The count column after censoring, before the export cast.
  censoredCountSql <- function(column, rule) {
    sprintf("CASE WHEN %s THEN -%s ELSE %s END", ruleCondition(rule), minValue, quote(column))
  }

  for (rule in rules) {
    if (columnName %in% rule$countColumns) {
      return(sprintf("CAST(%s AS BIGINT)", censoredCountSql(columnName, rule)))
    }
  }

  if (columnType %in% c("DOUBLE", "FLOAT")) {
    if (columnName %in% csvFixedDecimalColumns[[tableName]]) {
      value <- sprintf("printf('%%.10f', %s)", quoted)
    } else {
      # whole numbers are written without a decimal part, as format() does in R
      value <- sprintf(
        "CASE WHEN %s = floor(%s) AND abs(%s) < 1e15 THEN CAST(CAST(%s AS BIGINT) AS VARCHAR) ELSE CAST(%s AS VARCHAR) END",
        quoted, quoted, quoted, quoted, quoted
      )
    }
  } else {
    value <- quoted
  }

  blankConditions <- character()
  for (rule in rules) {
    if (columnName %in% rule$blankColumns) {
      condition <- if (rule$blankWhen == "post_censor_count_negative") {
        sprintf("%s < 0", censoredCountSql(rule$countColumns, rule))
      } else {
        ruleCondition(rule)
      }
      blankConditions <- c(blankConditions, condition)
    }
  }
  if (length(blankConditions) > 0) {
    value <- sprintf(
      "CASE WHEN %s THEN NULL ELSE %s END",
      paste(blankConditions, collapse = " OR "), value
    )
  }
  return(value)
}

appendFileContents <- function(from, to, chunkBytes = 64 * 1024^2) {
  input <- file(from, "rb")
  output <- file(to, "ab")
  on.exit({
    close(input)
    close(output)
  })
  repeat {
    bytes <- readBin(input, what = "raw", n = chunkBytes)
    if (length(bytes) == 0) {
      break
    }
    writeBin(bytes, output)
  }
  invisible(TRUE)
}

# Exports an Andromeda table to csv using a single DuckDB COPY, so rows are
# streamed from DuckDB to disk and never loaded into R. If the csv already
# exists (results from an earlier job folder), the rows are appended without a
# second header.
exportTableToCsvWithSql <- function(
    andromeda,
    tableName,
    csvFile,
    minCellCount = 0,
    censorRules = loadResultsCensoringRules(),
    jobName = NULL
){
  columns <- DBI::dbGetQuery(
    andromeda,
    sprintf("DESCRIBE %s", DBI::dbQuoteIdentifier(andromeda, tableName))
  )
  exportNames <- SqlRender::camelCaseToSnakeCase(columns$column_name)
  rules <- bindCensoringRules(
    censorRules[[SqlRender::camelCaseToSnakeCase(tableName)]],
    stats::setNames(columns$column_name, exportNames),
    tableName,
    jobName
  )
  selectColumns <- vapply(
    seq_len(nrow(columns)),
    function(i) {
      sprintf(
        "%s AS %s",
        csvColumnExpression(
          tableName = tableName,
          columnName = columns$column_name[i],
          columnType = columns$column_type[i],
          minCellCount = minCellCount,
          rules = rules
        ),
        exportNames[i]
      )
    },
    character(1)
  )

  appendToExisting <- file.exists(csvFile)
  targetFile <- if (appendToExisting) paste0(csvFile, ".part") else csvFile
  on.exit(if (appendToExisting) unlink(targetFile), add = TRUE)

  sql <- sprintf(
    "COPY (SELECT %s FROM %s) TO '%s' (FORMAT CSV, HEADER %s)",
    paste(selectColumns, collapse = ", "),
    DBI::dbQuoteIdentifier(andromeda, tableName),
    gsub("'", "''", normalizePath(targetFile, winslash = "/", mustWork = FALSE)),
    if (appendToExisting) "false" else "true"
  )
  rowsWritten <- DBI::dbExecute(andromeda, sql)

  if (appendToExisting) {
    appendFileContents(from = targetFile, to = csvFile)
  }
  return(invisible(rowsWritten))
}

# this function exports Andromeda tables to csv results
exportAndromedaSubfilesToCsv <- function(
    executionPath,
    outputFolder,
    csvFilePrefix = 'c_',
    minCellCount = 0,
    tablesToExport = c("analysisRef", "covariateRef",
                       "targetCovariatesContinuous", "targetCovariates",
                       "riskFactorCovariatesContinuous", "riskFactorCovariates",
                       "caseSeriesCovariatesContinuous", "caseSeriesCovariates",
                       "timeToEvent", "incidenceSummary", "targetDef", "outcomeDef",
                       "tarDef", "ageGroupDef", "subgroupDef", "targetOutcomeRef",
                       "rechallengeFailCaseSeries", "dechallengeRechallenge")
){
  censorRules <- loadResultsCensoringRules()

  if(!dir.exists(outputFolder)){
    message('Creating outputFolder directory')
    dir.create(outputFolder, recursive = TRUE)
  } else{
    message('Removing any existing results in outputFolder directory')
    tableName <- SqlRender::camelCaseToSnakeCase(tablesToExport)
    for(tbl in tableName){
      if(file.exists(file.path(outputFolder, paste0(csvFilePrefix,tbl, '.csv')))){
        message(paste0('Removing old ', paste0(csvFilePrefix,tbl, '.csv')))
        file.remove(file.path(outputFolder, paste0(csvFilePrefix,tbl, '.csv')))
      }
    }
  }

  csvTrackerFile <- file.path(outputFolder,'tracker.rds')
  tracker <- list(
    analysisRefTracker = c(),
    covariateRefTracker = c()
  )
  saveRDS(tracker, csvTrackerFile)

  folderNames <- dir(executionPath)
  isDir <- dir.exists(file.path(executionPath, folderNames))
  folderNames <- folderNames[isDir]

  # for each folder load covariates, covariates_continuous,
  # covariate_ref and analysis_ref
  for (folderName in folderNames) {

    if(file.exists(file.path(executionPath, folderName, 'result'))){
      message(paste0('Loading andromeda result at ', file.path(executionPath, folderName)))
      andromeda <- Andromeda::loadAndromeda(
        fileName = file.path(executionPath, folderName, 'result')
      )
      message(paste0('Loaded andromeda result at ', file.path(executionPath, folderName),
                     ' with tables: ', paste(names(andromeda), collapse = ', ')))

      tryCatch({
        for (table in tablesToExport) {

        # export to snake case
        tableToExport <- SqlRender::camelCaseToSnakeCase(table)

        if(!is.null(andromeda[[table]])){
          # export the table to a csv file

          # remove redundant cov_ref and analysis_ref; removeRedundant updates
          # andromeda in place, so its result must not be re-assigned here
          removeRedundant(
            andromeda = andromeda,
            tableName = table,
            csvTrackerFile = csvTrackerFile
          )

          message(paste0('Exporting table ', table, ' from ', folderName))
          tableStart <- Sys.time()
          rowsWritten <- exportTableToCsvWithSql(
            andromeda = andromeda,
            tableName = table,
            csvFile = file.path(outputFolder, paste0(csvFilePrefix, tableToExport, ".csv")),
            minCellCount = minCellCount,
            censorRules = censorRules,
            jobName = folderName
          )
          message(paste0(
            'Finished exporting table ', table, ': ',
            format(rowsWritten, big.mark = ',', scientific = FALSE, trim = TRUE), ' rows in ',
            round(as.numeric(difftime(Sys.time(), tableStart, units = 'mins')), 1), ' min'
          ))
        }
        }
      }, finally = {
        # Close each job result before opening the next one. Otherwise a large
        # number of jobs can leave DuckDB connections and caches resident.
        Andromeda::close(andromeda)
      })

    }

  }

  # add empty csv files for results that are not generated
  addMissingCsvs(
    outputFolder = outputFolder,
    tablesToExport = tablesToExport,
    csvFilePrefix = csvFilePrefix
    )

  # adding txt file that confirms export completed
  confirmExport(outputFolder)

return(invisible(TRUE))
}


addMissingCsvs <- function(
  outputFolder,
  tablesToExport,
  csvFilePrefix
){

  requiredTables <- SqlRender::camelCaseToSnakeCase(tablesToExport)
  presentTables <- gsub('.csv', '', gsub(csvFilePrefix, '', dir(outputFolder)))

  if(sum(!requiredTables %in% presentTables) > 0){
    missingTables <- requiredTables[!requiredTables %in% presentTables]
    tableDetails <- utils::read.csv(system.file('settings/resultsDataModelSpecification.csv',package = 'Characterization'))

    for(missingTable in missingTables){
      columnNames <- tableDetails$column_name[tableDetails$table_name == missingTable]

      df <- t(data.frame(rep(1, length(columnNames))))
      colnames(df) <- columnNames

      utils::write.csv(
        x = df[-1,],
        file = file.path(outputFolder, paste0(csvFilePrefix,missingTable , '.csv')),
        row.names = FALSE
        )

    }
  }

  return(invisible(TRUE))
}


removeRedundant <- function(
    andromeda,
    tableName,
    csvTrackerFile
){

  # Only analysisRef and covariateRef are de-duplicated. Return other tables
  # untouched; the caller must not re-assign them (that copies the table in DuckDB).
  if (!tableName %in% c("analysisRef", "covariateRef")) {
    return(andromeda[[tableName]])
  }

  tracker <- readRDS(csvTrackerFile)

  if (tableName == "analysisRef") {
    andromeda[[tableName]] <- as.data.frame(andromeda[[tableName]]) %>%
      dplyr::mutate(
        uniqueId = paste0(.data$settingId, "-", as.character(format(as.double(.data$analysisId), nsmall = 0, scientific = FALSE, trim = TRUE )))
      ) %>%
      dplyr::filter( # need to filter analysis_id and setting_id
        !.data$uniqueId %in% tracker$analysisRefTracker
      )

    uniqueId <- andromeda[[tableName]] %>% dplyr::select("uniqueId") %>% dplyr::pull()

    andromeda[[tableName]] <- andromeda[[tableName]] %>%
      dplyr::select(-"uniqueId")

    tracker$analysisRefTracker <- unique(c(tracker$analysisRefTracker, uniqueId))
  }
  if (tableName == "covariateRef") { # this could be problematic as may have differnet covariate_ids
    andromeda[[tableName]] <- as.data.frame(andromeda[[tableName]]) %>%
      dplyr::mutate(
        uniqueId = paste0(.data$settingId, "-", as.character(format(as.double(.data$covariateId), nsmall = 0, scientific = FALSE, trim = TRUE )))
      ) %>%
      dplyr::filter( # need to filter covariate_id and setting_id
        !.data$uniqueId %in% tracker$covariateRefTracker
      )

    uniqueId <- andromeda[[tableName]] %>% dplyr::select("uniqueId") %>% dplyr::pull()

    andromeda[[tableName]] <- andromeda[[tableName]] %>%
      dplyr::select(-"uniqueId")

    tracker$covariateRefTracker <- unique(c(tracker$covariateRefTracker, uniqueId))
  }

  # save the updated tracker
  saveRDS(object = tracker, file = csvTrackerFile)

  # return the filtered object
  return(andromeda[[tableName]])
}

exportAttrition <- function(
    executionPath,
    outputFolder,
    csvFilePrefix = 'c_',
    minCellCount = 0
){

  # export target attrition
  if(file.exists(file.path(executionPath, 'target_attrition', 'result'))){
    andromeda <- Andromeda::loadAndromeda(file.path(executionPath, 'target_attrition', 'result'))

    # censor
    data <- andromeda$target_attrition %>% dplyr::mutate(
      nEvents = ifelse(.data$nEvents < !!minCellCount & .data$nEvents > 0, -1*minCellCount, .data$nEvents),
      nPeople = ifelse(.data$nPeople < !!minCellCount & .data$nPeople > 0, -1*minCellCount, .data$nPeople)
    ) %>%
      dplyr::collect()

    colnames(data) <- SqlRender::camelCaseToSnakeCase(colnames(data))

    # save the attrition
    utils::write.csv(
      x = data,
      file = file.path(outputFolder, paste0(csvFilePrefix, 'target_attrition', '.csv')),
      row.names = FALSE
        )
  }

  # export case attrition
  if(file.exists(file.path(executionPath, 'case_attrition', 'result'))){
    andromeda <- Andromeda::loadAndromeda(file.path(executionPath, 'case_attrition', 'result'))

    # censor
    data <- andromeda$case_attrition %>% dplyr::mutate(
      nEvents = ifelse(.data$nEvents < !!minCellCount & .data$nEvents > 0, -1*minCellCount, .data$nEvents),
      nPeople = ifelse(.data$nPeople < !!minCellCount & .data$nPeople > 0, -1*minCellCount, .data$nPeople)
    ) %>%
      dplyr::collect()

    colnames(data) <- SqlRender::camelCaseToSnakeCase(colnames(data))

    # save the attrition
    utils::write.csv(
      x = data,
      file = file.path(outputFolder, paste0(csvFilePrefix, 'case_attrition', '.csv')),
      row.names = FALSE
    )
  }

  return(invisible(TRUE))
}



exportCounts <- function(
    executionPath,
    outputFolder,
    csvFilePrefix = 'c_',
    minCellCount = 0
){

  # export target attrition
  if(file.exists(file.path(executionPath, 'target_counts', 'result'))){
    andromeda <- Andromeda::loadAndromeda(file.path(executionPath, 'target_counts', 'result'))

    # censor
    data <- andromeda$target_counts %>% dplyr::mutate(
      nEvents = ifelse(.data$nEvents < !!minCellCount & .data$nEvents > 0, -1*minCellCount, .data$nEvents),
      nPeople = ifelse(.data$nPeople < !!minCellCount & .data$nPeople > 0, -1*minCellCount, .data$nPeople)
    ) %>%
      dplyr::collect()

    colnames(data) <- SqlRender::camelCaseToSnakeCase(colnames(data))

    # save the attrition
    utils::write.csv(
      x = data,
      file = file.path(outputFolder, paste0(csvFilePrefix, 'target_counts', '.csv')),
      row.names = FALSE
    )
  }

  # export case attrition
  if(file.exists(file.path(executionPath, 'case_counts', 'result'))){
    andromeda <- Andromeda::loadAndromeda(file.path(executionPath, 'case_counts', 'result'))

    # censor if the cases or non-cases are < min count
    remove <- andromeda$case_counts %>% dplyr::filter(
      .data$nEvents < !!minCellCount & .data$nEvents > 0,
      .data$nPeople < !!minCellCount & .data$nPeople > 0
    ) %>%
      dplyr::select("characterizationCaseId") %>%
      dplyr::distinct() %>%
      dplyr::mutate(
        filter = TRUE
      ) %>%
      dplyr::collect()

    data <- andromeda$case_counts %>%
      dplyr::left_join(
        y = remove,
        by = "characterizationCaseId",
        copy = TRUE
        ) %>%
      dplyr::mutate(filter = dplyr::if_else(is.na(.data$filter), FALSE,.data$filter)) %>%
      dplyr::mutate(
        nEvents = ifelse(.data$filter, NA, .data$nEvents),
        nPeople = ifelse(.data$filter, NA, .data$nPeople)
      ) %>%
      dplyr::select(-"filter") %>%
      dplyr::collect()

    colnames(data) <- SqlRender::camelCaseToSnakeCase(colnames(data))

    # save the attrition
    utils::write.csv(
      x = data,
      file = file.path(outputFolder, paste0(csvFilePrefix, 'case_counts', '.csv')),
      row.names = FALSE
    )
  }

  return(invisible(TRUE))
}



