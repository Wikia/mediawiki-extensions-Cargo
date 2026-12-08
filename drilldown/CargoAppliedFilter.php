<?php
/**
 * Defines a class, CargoAppliedFilter, that adds a value or a value range
 * onto a CargoFilter instance.
 *
 * Based heavily on SD_AppliedFilter.php in the Semantic Drilldown extension.
 *
 * @author Yaron Koren
 * @ingroup Cargo
 */

class CargoAppliedFilter {
	public $filter;
	public $values = [];
	public $search_terms;
	public $lower_date;
	public $upper_date;
	public $lower_date_string;
	public $upper_date_string;

	public static function create( $filter, $values, $search_terms = null, $lower_date = null,
		$upper_date = null ) {
		$af = new CargoAppliedFilter();
		$af->filter = $filter;
		if ( $search_terms != null ) {
			$af->search_terms = [];
			foreach ( $search_terms as $search_term ) {
				$af->search_terms[] = htmlspecialchars( $search_term );
			}
		}
		if ( $lower_date != null ) {
			$af->lower_date = $lower_date;
			$af->lower_date_string = CargoDrilldownUtils::monthToString( $lower_date['month'] ) .
				" " . $lower_date['day'] . ", " . $lower_date['year'];
		}
		if ( $upper_date != null ) {
			$af->upper_date = $upper_date;
			$af->upper_date_string = CargoDrilldownUtils::monthToString( $upper_date['month'] ) .
				" " . $upper_date['day'] . ", " . $upper_date['year'];
		}
		if ( !is_array( $values ) ) {
			$values = [ $values ];
		}
		foreach ( $values as &$value ) {
			$value = htmlspecialchars( $value );
		}
		foreach ( $values as $val ) {
			$filter_val = CargoFilterValue::create( $val, $filter );
			$af->values[] = $filter_val;
		}
		return $af;
	}

	/**
	 * Returns a string that adds a check for this filter/value
	 * combination to an SQL "WHERE" clause.
	 */
	public function checkSQL() {
		$cdb = CargoUtils::getDB( DB_REPLICA );

		if ( $this->filter->fieldDescription->mIsList ) {
			$fieldTableName = $this->filter->tableName . '__' . $this->filter->name;
			$fieldTableAlias = $this->filter->tableAlias . '__' . $this->filter->name;
			$value_field =
				CargoUtils::escapedFieldName( $cdb, [ $fieldTableAlias => $fieldTableName ],
					'_value' );
		} else {
			$value_field =
				CargoUtils::escapedFieldName( $cdb,
					[ $this->filter->tableAlias => $this->filter->tableName ],
					$this->filter->name );
		}
		$sql = "(";
		if ( $this->search_terms != null ) {
			foreach ( $this->search_terms as $i => $search_term ) {
				if ( $i > 0 ) {
					$sql .= ' OR ';
				}
				$sql .= $value_field . ' ' . $cdb->buildLike( $cdb->anyString(), $search_term, $cdb->anyString() );
			}
		}
		if ( $this->lower_date != null ) {
			$date_string = self::dateBoundToQuotedString( $cdb, $this->lower_date );
			$sql .= "date($value_field) >= date($date_string) ";
		}
		if ( $this->upper_date != null ) {
			if ( $this->lower_date != null ) {
				$sql .= " AND ";
			}
			$date_string = self::dateBoundToQuotedString( $cdb, $this->upper_date );
			$sql .= "date($value_field) <= date($date_string) ";
		}
		foreach ( $this->values as $i => $fv ) {
			// Add an OR if filter also has search terms in addition to normal filter values
			if ( $this->search_terms != null && $i == 0 ) {
				$sql .= " OR ";
			}
			if ( $i > 0 ) {
				$sql .= " OR ";
			}
			if ( $fv->is_other ) {
				$checkNullOrEmptySql = "$value_field IS NULL " . ( $cdb->getType() == 'postgres' ? '' :
						"OR $value_field = '' " );
				$notOperatorSql = ( $cdb->getType() == 'postgres' ? "not" : "!" );
				$sql .= "($notOperatorSql ($checkNullOrEmptySql ";
				foreach ( $this->filter->possible_applied_filters as $paf ) {
					$sql .= " OR " . $paf->checkSQL();
				}
				$sql .= "))";
			} elseif ( $this->filter->fieldDescription->mIsHierarchy && preg_match( "/^~within_(.+)/", $fv->text ) ) {
				$matches = [];
				if ( preg_match( "/^~within_(.+)/", $fv->text, $matches ) ) {
					$value = $matches[1];
					$hierarchyTableAlias = $this->filter->tableAlias . '__' . $this->filter->name . '__hierarchy';
					$drilldownHierarchyRoot =
						CargoDrilldownHierarchy::newFromWikiText( $this->filter->fieldDescription->mHierarchyStructure );
					$stack = new SplStack();
					// preorder traversal of the tree
					$stack->push( $drilldownHierarchyRoot );
					while ( !$stack->isEmpty() ) {
						/** @var CargoHierarchyTree $node */
						$node = $stack->pop();
						if ( $node->mRootValue === $value ) {
							$drilldownHierarchyRoot = $node;
							break;
						}
						for ( $i = count( $node->mChildren ) - 1; $i >= 0; $i-- ) {
							$stack->push( $node->mChildren[$i] );
						}
					}
					$leftCond = " $hierarchyTableAlias._left >= $node->mLeft";
					$rightCond = " $hierarchyTableAlias._right <= $node->mRight";
					$sql .= "( (" . $leftCond . ") AND (" . $rightCond . ") )";
				}
			} elseif ( $fv->is_none ) {
				// For some reason, 0 values are treated as
				// blank, so we need the "!= 0" check.
				// @todo - is the "blank" check even needed for SQLite?
				$checkNullOrEmptySql = ( $cdb->getType() == 'sqlite' ? "($value_field = '' AND $value_field != 0) OR " : '' ) .
					"$value_field IS NULL";
				$sql .= "($checkNullOrEmptySql) ";
			} elseif ( $this->filter->fieldDescription->isDateOrDatetime() ) {
				if ( $this->filter->fieldDescription->mIsList ) {
					$dateFieldTableAlias = $this->filter->tableAlias . '__' . $this->filter->name;
					$date_field = $cdb->addIdentifierQuotes( $dateFieldTableAlias ) . '._value';
				} else {
					$date_field = $cdb->addIdentifierQuotes( $this->filter->tableAlias ) . '.' . $cdb->addIdentifierQuotes( $this->filter->name );
				}
				[ $yearValue, $monthValue, $dayValue ] = CargoUtils::getDateFunctions( $date_field );
				// The date parts come straight from the request, so
				// force them to integers before they reach the SQL.
				$year = (int)$fv->year;
				$month = (int)$fv->month;
				$day = (int)$fv->day;
				$endYear = (int)$fv->end_year;
				if ( $fv->time_period == 'day' ) {
					$sql .= "$yearValue = $year AND $monthValue = $month AND $dayValue = $day ";
				} elseif ( $fv->time_period == 'month' ) {
					$sql .= "$yearValue = $year AND $monthValue = $month ";
				} elseif ( $fv->time_period == 'year' ) {
					$sql .= "$yearValue = $year ";
				} else { // if ( $fv->time_period == 'year range' ) {
					$sql .= "$yearValue >= $year AND $yearValue <= $endYear ";
				}
			} elseif ( $fv->is_numeric ) {
				if ( $fv->lower_limit && $fv->upper_limit ) {
					$sql .= "($value_field >= {$fv->lower_limit} AND $value_field <= {$fv->upper_limit}) ";
				} elseif ( $fv->lower_limit ) {
					$sql .= "$value_field > {$fv->lower_limit} ";
				} elseif ( $fv->upper_limit ) {
					$sql .= "$value_field < {$fv->upper_limit} ";
				}
			} else {
				$value = $fv->text;
				$value = addslashes( html_entity_decode( $value ) );
				$sql .= "$value_field = '$value'";
			}
		}
		$sql .= ")";
		return $sql;
	}

	/**
	 * Builds a quoted 'YYYY-MM-DD' SQL literal from a date-range bound
	 * taken from the _lower_<field> / _upper_<field> request arrays.
	 * The parts are user input, so each one is forced to an integer.
	 *
	 * @param \Wikimedia\Rdbms\IDatabase $cdb
	 * @param array $date with 'year', 'month' and 'day' keys
	 * @return string
	 */
	private static function dateBoundToQuotedString( $cdb, $date ) {
		$year = (int)( $date['year'] ?? 0 );
		$month = (int)( $date['month'] ?? 0 );
		$day = (int)( $date['day'] ?? 0 );
		return $cdb->addQuotes( sprintf( '%04d-%02d-%02d', $year, $month, $day ) );
	}

	public function getQueryParts( $mainTableName ) {
		$cdb = CargoUtils::getDB( DB_REPLICA );

		$tableNames = [];
		$conds = [];
		$joinConds = [];
		$fieldTableName = $this->filter->tableName;
		$fieldTableAlias = $this->filter->tableAlias;
		$fieldName = $this->filter->name;

		$conds[] = $this->checkSQL();

		if ( $this->filter->fieldDescription->mIsList ) {
			$fieldTableName = $this->filter->tableName . '__' . $this->filter->name;
			$fieldTableAlias = $this->filter->tableAlias . '__' . $this->filter->name;
			$fieldName = '_value';
			$tableNames[$fieldTableAlias] = $fieldTableName;
			$joinConds[$fieldTableAlias] =
				CargoUtils::joinOfMainAndFieldTable( $cdb,
					[ $this->filter->tableAlias => $this->filter->tableName ],
					[ $fieldTableAlias => $fieldTableName ] );
		}

		if ( $this->filter->fieldDescription->mIsHierarchy ) {
			$hierarchyTableName = $this->filter->tableName . '__' . $this->filter->name . '__hierarchy';
			$hierarchyTableAlias = $this->filter->tableAlias . '__' . $this->filter->name . '__hierarchy';
			$tableNames[$hierarchyTableAlias] = $hierarchyTableName;
			$joinConds[$hierarchyTableAlias] =
				CargoUtils::joinOfSingleFieldAndHierarchyTable( $cdb,
					[ $fieldTableAlias => $fieldTableName ], $fieldName, [
						$hierarchyTableAlias => $hierarchyTableName,
					] );
		}

		return [ $tableNames, $conds, $joinConds ];
	}

	/**
	 * Gets an array of all values that this filter has.
	 */
	public function getAllOrValues() {
		$possible_values = [];
		if ( $this->filter->fieldDescription->mIsList ) {
			$tableName = $this->filter->tableName . '__' . $this->filter->name;
			$tableAlias = $this->filter->tableAlias . '__' . $this->filter->name;
			$value_field = '_value';
		} else {
			$tableName = $this->filter->tableName;
			$tableAlias = $this->filter->tableAlias;
			$value_field = $this->filter->name;
		}
		$table = [ $tableAlias => $tableName ];

		$cdb = CargoUtils::getDB( DB_REPLICA );
		$res = $cdb->select( $table, "DISTINCT " . $cdb->addIdentifierQuotes( $value_field ) );
		foreach ( $res as $row ) {
			$possible_values[] = $row->$value_field;
		}
		return $possible_values;
	}

}
