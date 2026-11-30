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

# How each table is censored in the csv export. A rule censors its count
# columns to -minCellCount when they are below minCellCount and blanks the
# columns calculated from them.
#   columns: count columns. A row is censored when any of them meets the test
#   test:    "lt"         value < minCellCount
#            "ltNotZero"  value < minCellCount and value != 0
#            "ltPositive" value < minCellCount and value > 0
#   blank:   columns set to NA for censored rows
censorRule <- function(columns, test, blank = character()) {
  list(columns = columns, test = test, blank = blank)
}

continuousStatColumns <- function(prefix = "") {
  stats <- c(
    "MinValue", "MaxValue", "AverageValue", "StandardDeviation", "MedianValue",
    "P10Value", "P25Value", "P75Value", "P90Value"
  )
  if (prefix == "") {
    stats <- paste0(tolower(substring(stats, 1, 1)), substring(stats, 2))
  }
  paste0(prefix, stats)
}

csvCensorRules <- list(
  targetCovariates = list(
    censorRule("sumValue", "lt", "averageValue")
  ),
  targetCovariatesContinuous = list(
    censorRule("countValue", "lt", continuousStatColumns())
  ),
  riskFactorCovariates = list(
    censorRule("caseSumValue", "ltPositive", "caseAverageValue"),
    censorRule("nonCaseSumValue", "ltPositive", "nonCaseAverageValue")
  ),
  riskFactorCovariatesContinuous = list(
    censorRule("caseCountValue", "ltPositive", continuousStatColumns("case")),
    censorRule("nonCaseCountValue", "ltPositive", continuousStatColumns("nonCase"))
  ),
  caseSeriesCovariates = list(
    censorRule("beforeSumValue", "ltNotZero", "beforeAverageValue"),
    censorRule("duringSumValue", "ltNotZero", "duringAverageValue"),
    censorRule("afterSumValue", "ltNotZero", "afterAverageValue")
  ),
  caseSeriesCovariatesContinuous = list(
    censorRule("beforeCountValue", "ltPositive", continuousStatColumns("before")),
    censorRule("duringCountValue", "ltPositive", continuousStatColumns("during")),
    censorRule("afterCountValue", "ltPositive", continuousStatColumns("after"))
  ),
  timeToEvent = list(
    censorRule("numEvents", "ltNotZero")
  ),
  dechallengeRechallenge = list(
    censorRule("numExposureEras", "ltNotZero"),
    censorRule("numPersonsExposed", "ltNotZero"),
    censorRule("numCases", "ltNotZero"),
    censorRule("dechallengeAttempt", "ltNotZero", "pctDechallengeAttempt"),
    censorRule(
      c("dechallengeFail", "dechallengeSuccess"), "ltNotZero",
      c("pctDechallengeFail", "pctDechallengeSuccess")
    ),
    censorRule("rechallengeAttempt", "ltNotZero", "pctRechallengeAttempt"),
    censorRule(
      c("rechallengeFail", "rechallengeSuccess"), "ltNotZero",
      c("pctRechallengeFail", "pctRechallengeSuccess")
    )
  ),
  incidenceSummary = list(
    censorRule("personsAtRiskPe", "ltNotZero"),
    censorRule("personsAtRisk", "ltNotZero"),
    censorRule("personOutcomesPe", "ltNotZero"),
    censorRule("personOutcomes", "ltNotZero"),
    censorRule("outcomesPe", "ltNotZero"),
    censorRule("outcomes", "ltNotZero")
  )
)

# incidence rates are blanked when the censored count they come from is negative
csvBlankWhenCensoredNegative <- list(
  incidenceSummary = c(
    incidenceRateP100py = "outcomes",
    incidenceProportionP100p = "personOutcomes"
  )
)

# columns written with a fixed 10 decimals
csvFixedDecimalColumns <- list(
  incidenceSummary = c("incidenceRateP100py", "incidenceProportionP100p")
)

# builds the SQL expression that exports one column. The output mirrors the R
# export: counts as integers, rates with a fixed 10 decimals, censoring applied
# before the rates that depend on it are blanked.
csvColumnExpression <- function(tableName, columnName, columnType, minCellCount) {
  quote <- function(column) paste0('"', column, '"')
  quoted <- quote(columnName)
  minValue <- format(minCellCount, scientific = FALSE, trim = TRUE)
  rules <- csvCensorRules[[tableName]]

  testSql <- function(column, test) {
    q <- quote(column)
    switch(
      test,
      lt = sprintf("%s < %s", q, minValue),
      ltNotZero = sprintf("%s < %s AND %s <> 0", q, minValue, q),
      ltPositive = sprintf("%s < %s AND %s > 0", q, minValue, q)
    )
  }

  # true when the rule censors the row; a NULL count is never censored
  ruleCondition <- function(rule) {
    paste0(
      "(",
      paste0("(", vapply(rule$columns, testSql, character(1), test = rule$test), ")", collapse = " OR "),
      ")"
    )
  }

  # the count column after censoring
  censoredCountSql <- function(column) {
    for (rule in rules) {
      if (column %in% rule$columns) {
        return(sprintf(
          "CASE WHEN %s THEN -%s ELSE %s END",
          ruleCondition(rule), minValue, quote(column)
        ))
      }
    }
    quote(column)
  }

  isCensoredCount <- any(vapply(rules, function(rule) columnName %in% rule$columns, logical(1)))
  if (isCensoredCount) {
    return(sprintf("CAST(%s AS BIGINT)", censoredCountSql(columnName)))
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
    if (columnName %in% rule$blank) {
      blankConditions <- c(blankConditions, ruleCondition(rule))
    }
  }
  sourceColumn <- csvBlankWhenCensoredNegative[[tableName]][columnName]
  if (!is.null(sourceColumn) && !is.na(sourceColumn)) {
    blankConditions <- c(blankConditions, sprintf("%s < 0", censoredCountSql(sourceColumn)))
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
    minCellCount = 0
){
  columns <- DBI::dbGetQuery(
    andromeda,
    sprintf("DESCRIBE %s", DBI::dbQuoteIdentifier(andromeda, tableName))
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
          minCellCount = minCellCount
        ),
        SqlRender::camelCaseToSnakeCase(columns$column_name[i])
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
            minCellCount = minCellCount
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



